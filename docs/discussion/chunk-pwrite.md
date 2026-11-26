# Chunk capacity, Append and internal repair writes

`CreateChunk(id, {capacity, preallocate})` specifies the user capacity and physical reservation policy. The SDK Append field is required, with expect_offset being specified. If this parameter is not provided, the system will return local EOF, instance, node, and disk status. The internal Client's page repair is limited by the sealed version and local bad page records.

| Operation | Capacity and EOF |
|---|---|
| Append | Starting from EOF. A transaction can cross the capacity within or at the threshold. New non-empty Append operations will be rejected after exceeding the threshold. |
| Internal Repair(Pages) | Only repair logical pages with recorded CRC errors in Sealed and BrokenReadOnly replicas, while retaining EOF. |
| Trim | Only allow processing of complete data pages at the end of Sealed Chunk. |

For example, when the capacity is 100, 95 bytes are appended first, followed by 20 bytes. The two actual write points are 0 and 95, with the EOF being 115. Continuing to append non-empty data will fail. After being sealed or marked as corrupted, normal Append operations will also be rejected.[Storage Layer Implementation](../../src/chunkserver/local_chunk.cc)

## spdk blob capacity and lifecycle

| Creation method | Physical allocation and timing of failures |
|---|---|
| SPDK, `preallocate=true` | Create uses the native thick spdk blob to reserve data pages with permanent header pages, overwriting capacity, and a footer page. The process is rounded up by cluster. If the reservation fails, `NoSpace` will be returned. |
| SPDK, `preallocate=false` | Create uses native thin spdk blobs, where one data cluster is reserved at the beginning, and the remaining data clusters are allocated during writing. The number of virtual clusters is limited by the device's geometry. Writing more data or writing the Seal of the footer may result in `NoSpace`. |
| Two SPDK strategies | If a write across the threshold requires occupying the original footer page, first call the `spdk_blob_resize` function for the same spdk blob to persist the new cluster mapping. Then continue writing data from the original footer position. The new footer will remain on the last page of the expanded spdk blob. The additional space used may be exhausted at this point. Finally, delete the data cluster. |
| File backend | Pre-allocation uses `fallocate(FALLOC_FL_KEEP_SIZE)`. After creation, the first slot stores a permanent header page, and the logical EOF is 0. Allocation is adjusted as needed based on actual writes. |

By default, SPDK Create reserves 8 MiB of physical space, with 1 MiB per cluster. After deducting the 14-byte headers and footers for the permanent header page and each data page, the default logical capacity is 8,351,772 bytes. When explicitly setting `capacity=C`, one permanent header page, `ceil(C / 4082)` data pages, and one footer page are used. By default, file creation uses the configured logical capacity and allocates space as needed. Explicit formatting of a new Blobstore uses `BS_CLEAR_WITH_WRITE_ZEROES`, ensuring that the unwritten areas used for tail scanning are read back with zeros. Existing devices will resume from the load state upon restart. [SPDK backend](../../src/chunkserver/spdk_chunk.cc) [SPDK Blobstore](https://spdk.io/doc/blob.html)

## Page layout, concurrency and recovery

- Each 4096-byte data page contains a 14-byte header and 4082 bytes of user data. The physical byte corresponding to the logical address `x` is calculated as `(1 + x / 4082) * 4096 + 14 + x % 4082`, with the result rounded to the nearest integer. The CRC32C binding version, Chunk ID, unique_id, logical page number, valid length, write sequence number, and data are included.
- Writes at EOF reuse the tail-page cache and Append path. Page repair fetches the valid bytes of a confirmed damaged page from an authoritative source. It rebuilds the page header using the target instance, page index and write sequence of the neighboring healthy pages, then writes the page back to the existing spdk blob. The sealed length bounds the last page.
- The modifications are serial to those of Chunk. Read uses the EOF that has already been published upon entry, which can be executed simultaneously with the overwrite of intermediate chunks. The same physical page can be visible through old or new CRCs, and mixing across multiple pages is allowed. If any page verification fails, the entire read operation returns an error. On the same RPC connection occupied by a write request, subsequent requests must wait, and overlapping read and write operations can use two channels.
- The successful ACK indicates that the data IO is complete. Unacknowledged multi-page writes may leave a combination of valid old and new pages. Writable restart restores the EOF based on verifiable backend information. Sealed ensures the length and sealing time are verified through the footer. Only the restored EOF is considered to determine whether further growth is allowed. Therefore, if actual data loss causes the EOF to fall back within the capacity, growth is allowed again. Regular Append does not write to the lifecycle journal. Formal page repairs record the remaining damaged range after synchronous readback. [Page format](../../include/kyte/protocol/chunk_format.h) [AIO failure and restart scenarios](../../tests/chaos/aio.py)

## Historical SPDK AIO overwrite experiment

On the 6 newly created O_DIRECT images in `/data00/tmp`, first write 4 full logical pages and 77 bytes of the tail using the existing ChunkServer RPC. Then, shut down the service. The probe uses the same ChunkFS, spdk blob, and page CRC code for fixed-point coverage. Finally, start an independent ChunkServer to read back from the original disk.

- All 3 full overwrites were successful. The modifications included one entire page, as well as 13 bytes across the page boundary (5 bytes at the end of the previous page, 8 bytes at the beginning of the next page). The 16,437 bytes read back from the service were all consistent with the independent expectations. The spdk blob ID within each mirror, the number of allocated clusters, the Chunk length, the lifecycle chunk_journal_sn, and the journal bytes remained stable.
- 3 times forced termination of probes between two full-page overwrites. Restarting resulted in reading the new value of the first target page and the old value of the second target page. RPC was successful and all CRC checks passed. The experiment verified the semantics of in-place writing and process interruption. The actual power failure, direct NVMe atomic writing capability, and random writing performance still require independent evaluation.

```bash
# Build the probe with Photon, SPDK and KYTE_BUILD_EXPERIMENTS enabled.
# Build chunkserver_chaos with KYTE_ENABLE_FAULT_INJECTION enabled.
python3 tests/experiments/probe_blob_overwrite.py \
  --probe EXPERIMENT_BUILD/kyte_blob_overwrite_probe \
  --chaos-server CHAOS_BUILD/chunkserver_chaos --data-dir /data00/tmp
```

The spdk blob ID, number of clusters, chunk_journal_sn, read-back data, and journal summary for each image have been archived.[Original results](../../tests/experiments/results/2026-11-18-blob-overwrite.json) [Experimental-driven](../../tests/experiments/probe_blob_overwrite.py)

Adding `--mode aligned` to the same command allows running experiments with 4 KiB logical offset. Three independent images wrote 8192 bytes from 4096 in logical space, overwriting three physical pages, while only two old boundary pages were read. Subsequently, 13 bytes were changed in 8192 and 16384, with the latter hitting some existing tail pages, and only one old page was read each time. After restarting the service, all 16,437 bytes were consistent with expectations, and the length, spdk blob, and journal remained stable. Additionally, three round-robin verifications were performed on wire v3 at that time. During the delay recovery period of the Append coroutine with EOF set to 4096, the second connection could read the old tail before ACK, and the read returns from the EOF that had been released exceeded `ReadPastEnd`. The Offset slot for the current ACK was 0 on all three occasions. These measurements cover early spdk blob fixed-point IO and Append paths. For the current contract regarding page repair, see [Replica repair](../publish/replica-repair.md). [Current original data](../../tests/experiments/results/2026-11-18-aligned-pwrite.json)

`--mode byte-offset` Verify any byte address on three independent mirrors. Writing 2 bytes from 4089 three times resulted in write operations on two pages. When the old CRC of the second page was deliberately corrupted, the probe refused to write before submission. Both physical pages matched the expected bytes before the fault injection (compared after restoring the injection bit). Writing 4090 bytes from 8180 resulted in writing one page at a time and reading zero old pages. Each round also included single-byte modifications of the same page, modifications of the same length but ending at a different position, continuous writing from the middle to the EOF, continuous writing from non-aligned EOFs, and zero-length writes. According to the readable-zero gap scheme, writing 1 byte from a length of 24,629 to position 600,001 required filling 575,372 bytes with zeros. In total, 141 physical pages were written, divided into 4 `WritePages` submissions. After reopening the ChunkServer on all three mirrors, each byte of the entire 600,002 bytes was checked against the production Read RPC. The spdk blob ID, allocated cluster size, and lifecycle journal were all stable.[Byte addressing experiment records](../../tests/experiments/results/2026-11-18-byte-pwrite.json)
