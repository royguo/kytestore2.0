# Sharing buffers between ChunkServer RPC and data pages

In this round, the ownership of pages for RPC Append/Read operations is unified. The need for two copies of data, which increases with the payload size, is eliminated. The RPC uses a full packet CRC32C. In V7, data pages consist of a 14-byte header and 4082 bytes of payload.[Current data page layout](../publish/chunk-layout.md)

## Data path

```text
Append: admission -> borrow pages for the full request -> recv(iovec payload views) + request CRC
        -> verify CRC -> lock Chunk and recheck offset -> merge tail prefix / compute page CRC -> SPDK
Read:   snapshot committed length and tail page -> borrow pages -> SPDK -> verify page CRC
        -> compute response CRC -> send(iovec header + payload views) -> return pages
```

The `ChunkBuffer` is defined in the `chunk_types.h` file. It stores a move-only `PageBuffer` block. Only the short iovec descriptors are copied, without any need to concatenate the payload. The head and tail sections can be cropped to any desired offset/length. The network does not send headers, footers, or padding within the pages. SPDK submits IO requests in batches, according to the specified batch_pages, without any need for staging. The file backend uses the same interface to allocate pages according to process budgets. RPC operations also avoid the need for entire blocks of input/output copies.

The network handles up to 64 payload fragments per batch, with support for short reads and writes, deadlines and cooperative scheduling. Photon vectored recv/send borrows descriptors from the stack. This avoids the extra heap allocation and descriptor copy in the readv/writev wrapper above 8 fragments. The shared PhotonWireIO loop advances partial transfers. The frame CRC is computed incrementally over the views in wire order. The page CRC in format 4 covers the Chunk ID, logical page index, valid length, payload and padding. Tail-page padding is zeroed. The 24-byte identity prefix lives on the stack and entails no payload copy. Pages are encoded one I/O batch at a time so a large request can start submitting before the owner finishes the entire request. New DMA blocks do not need to be zeroed in full before use.

## State and lifetime

- Append does not hold a Chunk write lock during reception. The lock is taken only after the request's CRC is passed, and the Writable, offset, and capacity are re-verified. CRC errors and incomplete reception will not trigger data writing. The first write marker is consistent with the existing isolation rules for failures.
- Append to non-full pages to retain old end-page snapshots for concurrent readers. Only copy the old valid prefix into the new first DMA page. The end-of-page cache is still subject to upper bounds, and no DMA page is allocated permanently for each chunk.
- Read obtains a committed end-page snapshot before any historical page IO waits. The result page is independent of subsequent Append/Delete/cache eviction operations. The successful response header is sent only after all pages have been verified and the entire response CRC has been completed. A subsequent CRC error will not reveal a partially successful result.
- Page borrowing must be released by the original owner before the backend is shut down. Page retention continues until SPDK is actually completed. Read page retention continues until the corresponding buffer is consumed by normal TCP send operations. A network disconnection will not cancel the submitted device IO, nor will it release the memory referenced in the callback in advance.
- Quota failure, allocation failure in progress, CRC failure, send/receive timeout, connection disconnection, and Stop are all returned by RAII for borrowing and quota access. The backend Close returns Conflict if there are still requests for borrowing or IO operations.

## Resource budgets

| Budget | Default | Meaning |
|---|---:|---|
| `request-dma-mib` / `KYTE_REQUEST_DMA_MIB` | 128 MiB | Request pages held during network and business processing. Rounded to batch_pages units |
| `io-depth` | 32 | Concurrent submissions of actual data IO. Controlled by independent semaphores |
| Short-term IO DMA Pool | batch_pages × io-depth × 4096 | Buffer for scalar/non-DMA calls, recovery, tail page reading, etc. |

When the request pool is initialized, a larger block of maximum valid IO and IO-depth is preheated, and these pages are touched to shift the cost of missing pages in the first large IO to before the service is ready. The size does not exceed the request pool capacity, and it can grow and reuse as needed. This is a fixed cache per owner, not increased based on the number of chunks. The downside is the startup time and minimum resident memory required. The `no-dma-cache` also disables the cache for both pools and preheats them. 128 MiB is the upper limit of capacity, not the allocation of 128 MiB per request. If the request length is zero, no pages are borrowed. Before borrowing pages, the total request quota is checked, and if some requests are occupied, waiting for the other part will result in a Busy error. If a single request exceeds the total pool capacity, a RequestTooLarge error is returned. If allocation fails, OutOfMemory is returned, and any borrowed parts are rolled back. These errors will not mark healthy Chunks as Broken.

Configuration verification requires that the request pool be able to accommodate a request that includes the current Chunk capacity and a maximum IO limit of 64 MiB, including non-aligned header and footer pages and DMA block rounding. For a default of 64 pages per block, the maximum 64 MiB payload requires slightly more than the physical buffer of 64 MiB. The pool cannot be simply configured to 64 MiB. The calculation is recalculated when batch_pages or Chunk capacity changes. Calculated at default 64 pages per block, a 64 MiB request occupies 64.25 MiB. Therefore, a 128 MiB pool cannot hold two such requests at the same time. The second request will return Busy. Concurrent capacity should be planned based on the physical block usage, not simply divided by the logical payload size. The device EAL space still needs to accommodate the device simulation memory, SPDK internal resources, and DMA pages. Actual allocation failures will not exceed the error boundary.

The request pool capacity is reserved by the process's External resources before SPDK initialization. Each borrowing and returning operation is billed separately. The startup plan calculates SPDK's request workspace based on `max(admission.max_inflight_bytes, request_dma_bytes)`, as DMA pages have replaced the original heap payload buffer. Short descriptors and error messages are covered by the working surplus. The file backend still follows the original admission workspace planning. The SPDK/EAL reservations are estimated conservatively and are not equivalent to the entire process's RSS/cgroup restrictions.

OpenMetrics, Remote Write and the summary logs report active request DMA bytes, their high-water mark, capacity, cached bytes and capacity rejections. They also report `io_wait` depth, bytes, peak and age of the oldest waiter. The existing `dma_wait` measures waits for the short-lived buffer pool. `io_pending` counts submitted data I/O.

## Where copies remain

- The main RPC path no longer uses full blocks for char[] input or Read response string.
- The committed tail page that has been cached is shared by the write coroutine and the reader. The old prefix is combined with the request for the DMA page, and the cache only copies the valid bytes of the page header and the new tail page. The read response copies the snapshot to its own reply page when taking over.
- The AIO testing results from the small segment vector writing show that splitting the 6-byte page header, using the old prefix, and adding the new payload will enable SPDK to copy the entire batch to the aligned buffer. The two DMA segments that are independent and page-aligned can directly access the kernel.[Measured tail page ownership and buffer addresses](spdk-blob-writes.md#tail-pages-and-vectored-writes)
- The convenient overload of string/string_view in LocalChunkStore requires copying between consecutive data and pages. RPC uses page overload.
- The SDK ReadInto directly receives the final output. The C read interface, which retains the semantics of "not modifying the target buffer in case of failure," still requires replication.
- CRC still requires scanning bytes. The normal TCP kernel replication and the simulated device replication of malloc bdev have not been eliminated. `page_copy_bytes`, `staging_copy_bytes`, and `tail_cache_fill_bytes` respectively count application layer page replication, staging replication, and tail page cache filling.

With high IO concurrency, DMA residency will eventually become a bottleneck. Re-evaluate the streaming Read of frame responses and the final CRC/status. The current semantics that require verification of the entire packet request CRC before writing does not change.

For verification and performance data, see [DMA comparative experiment](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-18-dma/README.md) and [Regression records](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/ut/results/2026-11-18-dma/README.md).
