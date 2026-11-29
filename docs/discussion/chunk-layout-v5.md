# Chunk disk layout V5

This document records the format of V5 and its actual measurements. For the current format, refer to [V7 data page layout](../publish/chunk-layout.md).

V5 permanently retains the first 4 KiB of the physical page for storing creation information for each chunk. User data starts from the second physical page. The file backend and spdk blob use the same header page and data page encoding. All intervals are left-closed and right-open, with integers encoded in little-endian format. The verification uses CRC32C Castagnoli.[Data pages and footers](../../include/kyte/protocol/chunk_format.h) · [Permanent header page](../../include/kyte/protocol/chunk_header.h)

## Permanent header page

The 0th page of both files and spdk blobs uses the same encoding. A single write operation creates the entire page. Append, internal repair writes, Seal, and Trim all skip this page. The header page stores creation information, with the latest EOF and lifecycle status maintained by the Chunk directory, journal, and recovery scans.

| Byte range | Field | Encoding and meaning |
|---|---|---|
| `[0,8)` | `magic_number` | Fixed bytes `4B 59 54 45 43 48 4E 4B`, which corresponds to the ASCII `KYTECHNK` |
| `[8,12)` | `layout_version` | u32, value 5 |
| `[12,16)` | `flags` | u32, bit 0 indicates the `preallocate` state at creation, and the remaining bits are 0 |
| `[16,24)` | `chunk_id` | u64, the logical Chunk ID allocated at the upper level |
| `[24,32)` | `unique_id` | u64, the identifier for creating this local physical replica |
| `[32,40)` | `create_time_us` | u64, the Unix time when ChunkServer created this physical replica, measured in microseconds |
| `[40,48)` | `capacity_bytes` | u64, the user-defined byte capacity specified during creation |
| `[48,50)` | `replica_type` | u16, fixed enumeration, 0 reserved, 1 represents `replica_1`, 2 represents `replica_3`, 3 represents `ec_6_3` |
| `[50,52)` | `ec_shard_index` | u16, for complete replicas, set `0xffff`. For `ec_6_3`, numbers 0 to 5 represent data shards, and numbers 6 to 8 represent verification shards. |
| `[52,4092)` | `reserved` | Write zero |
| `[4092,4096)` | `header_crc32c` | u32, covering `[0,4092)`, including a reserved area |

Each physical creation uses Linux `getrandom` to generate a non-zero 64-bit `unique_id`. After the same ID is deleted and recreated, it will be re-assigned. Upon restart, the original value is read back from the Create journal or checkpoint. Directories are identified using `(chunk_id, unique_id)` for local instances. The creation time is recorded as Unix microseconds. Journal V9 and chunk meta checkpoint V8 record creation identifiers, capacity, allocation strategies, and replica types. [Creation identifier generated](../../src/chunkserver/chunk_header.cc) · [Metadata encoding](../../include/kyte/protocol/metadata_format.h)

This section records the shard tags from version V5. Currently, internal clients pass in the determined physical role and EC shard number when creating a Chunk. The public Chunk creation parameters include capacity and pre-allocation, while the creation contract of the Blob determines the replica mode. Independently created Chunks use replica_1. During reconstruction, the target uses the header and CRC context of the new local instance.[Current SDK interface](client-library.md)

## Data region and seal footer

```text
Offset within the file or spdk blob
0          4096          8192
| header   | data page 0 | data page 1 | ... |
```

Each data page stores CRC32C in the range of `[0,4)`, u16 effective length in the range of `[4,6)`, and up to 4090 bytes of user data in the range of `[6,4096)`. The unused tail is filled with zeros. The page number always refers to the logical data page number, starting from 0. The following formula provides the mapping from the object's position to the device's LBA, which is managed by Blobstore.

```text
page_index        = user_offset / 4090
blob_byte_offset  = (1 + page_index) * 4096 + 6 + user_offset % 4090
page_crc32c       = CRC32C(LE64(5) || LE64(chunk_id) || LE64(unique_id)
                           || LE64(page_index) || page[4:4096])
```

The file is placed in `(1 + ceil(logical_eof / 4090)) * 4096` for sealing. The spdk blob places the footer in the last 4 KiB slot of the current logical size. The slot is reserved before sealing, and data is written only after sealing. The `[0,4)` of the footer's CRC32C is stored over the `[4,4096)`, `[4,8)` is set to zero, and `[8,32)` stores a zero-filled `KYTE-SEALED-1`. Subsequently, u64 values are stored in order to represent `layout_version`, `chunk_id`, `logical_eof`, `seal_time`, `unique_id`, with `[72,4096)` set to zero. For ordinary Append operations, continuous DMA pages are used for submission.

## Create and restart

Create first maps the spdk blob and persist the header page. Then, persist the Create journal, and finally publish the memory directory. The number of underlying physical writes is also affected by the Blobstore allocation mapping. The mapping of the spdk blob includes xattr storage of `chunk_id`, `unique_id`, and CRC32C, which are submitted together with the native creation. When opening, check the header page using the expected identity and creation options in the directory. If the CRC or identity of the header page does not match, isolate the Chunk. The disk format is declared by the store type of the spdk blob or the disk identifier at the file backend. Only matching storage is allowed in V5.

Empty and nonempty Chunks have the same permanent header. Recovery builds the directory from the `chunk_meta_checkpoint` and `chunk_op_journal`. For a Sealed Chunk it verifies the footer for the current instance. For a Writable Chunk it first checks the possible Seal footer location, then scans forward from the last user data page indicated by the checkpoint. A length hint of 0 starts the scan at physical page 1. An all-zero physical page ends the Chunk at the page boundary. A valid short page gives the EOF within that page. A nonzero invalid page or a footer from another instance marks the Chunk Broken. A valid Trim on a Sealed Chunk preserves its header, footer and sealed length. [EOF scan policy](../../include/kyte/chunk_recovery.h)

The first Append starts from data slot 1 and is submitted as a regular data batch. Since the head page has been persisted in Create, this Append eliminates the need for a separate flush to replace the EMPTY marker in V4. Thin allocation still requires persisting the native allocation mapping when transitioning to a new cluster. Expansion and Seal also have their own persistence boundaries.[AIO restart and failure verification](../../tests/chaos/aio.py)

## spdk blob allocation policies

The two strategies share the same page format, with the selection granularity being each Create operation. The difference lies in the timing of retrieving data from the Blobstore idle pool by the cluster.[SPDK Blobstore allocation description](https://spdk.io/doc/blob.html#blob_pg_thin_provisioning)

| | Thick preallocation | Thin allocation |
|---|---|---|
| Create | Allocates data for the initial capacity at once. Create can fail if there is insufficient space. | Establish a logical range. V5 writes to the permanent header page, which occupies the first cluster. The rest can be allocated as needed. |
| Append | Write data directly within the reserved range. When crossing the initial capacity according to existing rules, additional space may still be required for expansion. | When writing to an unallocated cluster for the first time, space is allocated and the mapping is persisted. If there is insufficient space, this write operation may result in `NoSpace`. |
| Applicable load | After creation, it is highly likely to fill up sequentially. Pay attention to write latency and capacity reservation. | Many Chunks remain empty or contain only a small amount of data. It is desirable to charge based on actual usage. |

On the current SPDK backend, `Sdk::CreateChunk(id)` uses pre-allocation. When the explicit capacity is provided, the caller's `preallocate` is used. If only `capacity` is provided, this boolean value is set to false by default. After successfully calling `sdk.GetChunkInfo(id, info)`, `info.preallocate` determines the creation strategy for this Chunk. In V5, empty objects occupy the first data cluster during permanent header page allocation. [SDK entry point](../../include/kytestore/sdk.h) · [Explicit options](../../include/kytestore/chunk_options.h) · [SPDK backend default values](../../include/kyte/spdk_chunk.h) · [Blobstore creation parameters](../../src/chunkserver/spdk_chunk.cc) · [Space exhaustion test](../../tests/chaos/aio.py)

At 128 MiB user capacity and a 1 MiB allocation cluster, V5 uses 1 header page, 32,817 data pages and 1 footer slot. Each preallocated object still occupies 129 MiB of data clusters. An empty, thinly allocated Writable V5 Chunk occupies 1 MiB after its header is written. Sixty thousand such empty objects occupy about 58.6 GiB plus Blobstore metadata. Sealing an empty thin Chunk also allocates the cluster containing its footer if the footer falls in a different cluster.

### First writes with thin allocation and precreation

When SPDK writes data to an unallocated cluster for the first time, it first allocates physical space and persists the mapping, before submitting the user data. Currently, ChunkServer shares a spdk blob IO channel. SPDK v25.09 coordinates concurrent allocation in the `need_cluster_alloc` queue of this channel. When multiple Chunks enter the unallocated area simultaneously, they wait for each other. Regular read and write operations that have already been mapped can continue to be submitted. The owner is relinquished during photon request coroutines and other callbacks. Device queues and in-transit resources are still shared by these requests. [SPDK Allocation Queue](https://github.com/spdk/spdk/blob/a2f2a0b2794366fe1e42b97061782aae25119457/lib/blob/blobstore.c#L2846-L2854) · [Submission of Mapped Pages](https://github.com/spdk/spdk/blob/a2f2a0b2794366fe1e42b97061782aae25119457/lib/blob/blobstore.c#L3168-L3226) · [ChunkServer IO Submission and Waiting](../../src/chunkserver/spdk_chunk.cc)

In the previous version of V4, using the three independent `/data00` SPDK AIO images, a 128 MiB chunk was measured. First, the first cluster was filled, then measurements were taken for thicker and thinner allocation objects in the next cluster, followed by Append operations of the same size. Each piece of user data consisted of 65,440 B, exactly covering 64 KiB physical pages. The following table shows the end-to-end time on the local SDK, with each bar representing P50/P95, in milliseconds. For concurrent processing of 1 and 4, there were 96 and 384 samples respectively. All Append operations and data read-back were verified. [Round-robin Distribution and Experimental Conditions](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-thin-cluster-allocation.json)

| Concurrently written Chunks | Thin allocation, first write in a new cluster | Thin allocation, next write in the same cluster | Preallocation at the same boundary |
|---|---|---|---|
| 1 | 1.28 / 1.70 | 1.06 / 1.40 | 0.94 / 1.26 |
| 4 | 2.06 / 3.04 | 1.22 / 1.67 | 1.35 / 1.85 |

For single concurrency, 36 tests were conducted for thick allocation and 36 tests for thin allocation for the 128 MiB Create operation. The median times were 4.05 ms and 3.91 ms, respectively. Both operations involve persistent Chunk identity and creating a journal. The difference between the two cannot directly indicate the benefits of using the backup spdk blob pool. [Measured Results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-thin-cluster-allocation.json) · [Actual Physical IO](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-chunk-header.json)

It is recommended to use pre-allocation for Chunks that undergo large IO sequential writes. When the upper layer knows the next Chunk ID in advance, it can initiate the normal creation of the next Chunk while there is still space available in the current Chunk. After the required replicas are successfully created, they can be released to the writing end. In this way, when data is switched, both physical allocation, actual header pages, and journal creation have been completed.

When the ID can only be determined after the request arrives, and the measured Create latency exceeds the business objectives, then evaluate the use of a spdk blob pool with a byte limit per disk. The native allocation is omitted, and the actual ID and creation identifier must still be bound, and the mapping, header page, and journal must be persisted before the release. The cluster ownership of the idle blob remains with itself, and it cannot complete the allocation for another thinly allocated blob that is growing. The backup objects must be able to distinguish themselves from orphan objects. When the pool is empty, a regular Create can be performed, and replenishment stops when there is insufficient disk space. The maintenance tasks are uniformly scheduled, and the replenishment tasks are executed by the original SPDK owner. [Existing Create Sequence](../../src/chunkserver/local_chunk.cc) · [Orphan Reconciliation](../../src/chunkserver/spdk_chunk.cc) · [Maintenance Task Entrance](../../src/service/chunkserver_host.cc)
