# ChunkServer metadata capacity management

2026-11-17, the first item of the scale reinforcement plan. The goal is to explicitly reject the addition of new metadata under a large number of Chunks, control the peak recovery rate, and ensure that existing Chunks continue to serve. Maintain single-write per Chunk, no WAL for ordinary Append operations, and best-effort recovery.

## Background and implementation scope

The authoritative directory `MemoryLocalKV` stores published Chunk and Deleted records that are pending recycling. The SPDK's physical locator is allocated as the actual number of mappings increases. The locator is released after deletion and flushing is successful. Concurrent creation only requires storing a transient pointer on the locator, with the wait queue placed on the owner's coroutine stack that performs metadata operations. Idle spdk blobs do not require the allocation of mutex locks or wait queues. When creating, the locator and handle quota are first allocated, and unused reservations are released if the native creation fails. Deleted records are retained with the original Delete chunk_journal_sn between physical recycling and directory release. Explicit Create operations with the same ID are mutually exclusive with background releases on the owner. Previously, `chunk_meta_checkpoint` would retain the complete decoded vector before copying it into the directory. The write side does not have the same record count limit as the read side.

This round continues to use the unordered_map + deque directory, SPDK map, and existing process allocator. A new `MetadataBudget` within the owner thread and a lightweight STL allocator have been added. No database, general caching framework, or other allocation mechanisms have been introduced. The shared model is still defined in `chunk_types.h`, capacity options are defined in `chunkserver_options.h`, and billing and statistics are handled in `metadata_budget.h`. Utility functions are placed within the class, and no new anonymous namespaces have been added. Directory methods are concentrated in `src/chunkserver/local_kv.cc`, while IO and lifecycle implementations are in `local_chunk.cc`. The same LocalKV interface is still used, with no additional runtime forwarding layers added.

## Limits and error semantics

| Item | Rule |
|---|---|
| Maximum number of records | `--metadata-max-records`, default and maximum value 10000000, minimum value 1 |
| Maximum byte limit | `--metadata-memory-mib`, default value is 64 MiB, minimum value is 1 MiB. This item is included in the startup memory planning. |
| Record count | The authoritative directory and physical locator **Each** cannot exceed the recorded limit. It is not the sum of both. Both preparing and Deleted items that are yet to be released occupy quota. |
| Byte count | The authoritative directory and locator **Sharing** byte quotas. Cover node, hash bucket, deque block / index, and the overlap of old and new spaces during expansion, with billing based on the actual available size of the allocator |
| Quota rejection | `MetadataLimitExceeded` / C `KYTESTORE_METADATA_LIMIT_EXCEEDED` / 31. Does not trigger global service failure backoff, does not mark as Broken |
| Process budget exhausted | Still `OutOfMemory` / 28. To distinguish from insufficient local metadata quota |
| Hot path | Existing records' Get/Put operations do not scale out or request metadata quota. Only category count is updated when the status truly changes. |

10M is the current upper bound for the number of records that can be stored. **Not the default 64 MiB capacity that promises to accommodate 10M Chunk objects.** Requiring the rejection of any increase in the number of records or bytes will result in failure. The SPDK locator, Deleted, and expansion peak usage will also consume space. Restarting is required after adjustments. If the configuration is lower than the existing data requirements, the recovery will fail, and it is not possible to skip the new snapshot to appear successful.

These allocations still involve traditional new/delete operations, with the original process being billed once. MetadataBudget is a sub-amount, and the same batch of bytes is not re-allocated into the total budget. When an excess of allocator size class is detected after temporary allocation, it is immediately released. The metric refers to managed active allocations, not RSS. In SPDK, internal C malloc, jemalloc reserved pages, and kernel resources still have their original boundaries.

## Create and rollback

1. The new ID's `PrepareCreate` assigns directory indexes and slots before the physical Create and journal operations. Version=0 indicates that it has not been published. Reclaimed IDs use the original slots. Before the new Create log is synchronized, the `chunk_meta_checkpoint` can still display the old Deleted status.
2. Prepare the locator before creating a spdk blob. Do not create new physical objects if quota is insufficient.
3. After physical creation and lifecycle storage completion, Put operations only write to the prepared slots, and no more memory is allocated for directory publication.
4. When a failure occurs, the directory reservation is revoked. Empty slots are added to the idle list for reuse in subsequent Create operations. The ID field of unpublished records is reused, without increasing the size of each KVRecord. Snapshots skip unpublished slots, and Get operations return Busy status.

Every five seconds, the backend checks for tombstones that have been confirmed to be physically reclaimed. After the current journal entries are synchronized and released, the directory returns the slots and resources to future creations. Canceled reservations and reclaimed tombstones share the available memory pool. The deque’s maximum capacity is limited by byte limits and can be reused later. orphaned spdk blobs that fail during the creation process can only be automatically reclaimed if the identities match, there are no directory references, and all allocated ranges have been verified as empty. Other objects are reserved for further investigation. [Recycling Conditions](lifecycle-recovery.md#replica-publication-and-isolation): When resource quotas are exhausted, reading, writing, sealing, deleting Chunks, and performing `chunk_meta_checkpoint` operations are still possible. However, these operations are still subject to the overall process budget and IO status constraints.

## Recovery from the `chunk_meta_checkpoint` and journal

- `chunk_meta_checkpoint` reads 256 records per batch, with each record being 64 bytes, totaling 16 KiB of encoding buffer. While decoding, it creates candidate directories that have not yet been made available to external services. It no longer retains the full decoding vector, nor does it process duplicate records and sort all records. Duplicate IDs are checked during insertion.
- After verifying the header, records, chunk_journal_sn, complete file CRC, footer, EOF, and journal anchor, the swap container publishes the directory without copying all the records. The failed directory is terminated as a candidate, and the output directory and ChunkMetaCheckpointInfo remain unchanged.
- Create, `chunk_meta_checkpoint` write/load, journal replay use the same record limit. Directory allocation is based on the same byte quota. Only Corruption / NotFound can enter the existing old snapshot rollback chain. Quota, OOM, and IO errors will directly terminate the startup process.
- Journal is replayed in bounded batches. Directory replay, resource or persistent failures may cause startup to be aborted. After the recovery read attempts for a single Chunk are exhausted, Broken and the original target state are synchronized to the journal, and other Chunks can be brought online. Background batch checks are performed on existing directory slots, with one object being reviewed per disk at the same time.
- `chunk_meta_checkpoint` workers prepare up to 65536 records and an encoding buffer before starting service, which can be reused. The encoding buffer is 64 KiB, and the incremental data occupies at most `min(4 MiB, metadata_byte_limit)` of the record space. The working space is taken into account in the process budget and the existing working headroom. Old directories are read in a sequential stream, and the owner only retrieves the same Writable lifecycle length in batches.

Here, "bounded recovery" means that the additional decoding space is fixed. The final authoritative directory remains proportional to the number of records and is subject to quota limits. The current snapshot body, recovery head, journal, and RPC version are 12, 1, 12, and 8 respectively. The release record of the journal is associated with the original Delete chunk_journal_sn. The snapshot and journal determine the persistence lifecycle phase, health status, and review flags, which are used by the backend to determine the review targets.[Recovery of Contracts](lifecycle-recovery.md)

## Observability and acceptance criteria

Period `metrics_metadata` summarizes records, preparation, locators, bytes, peak, limits, rejected, and the number of records in each state. OpenMetrics / Remote Write provides same-origin metrics and does not create high cardinality tags based on Chunk ID. See [metrics](chunkserver-metrics.md).

The rejection of acceptance coverage quota occurs before physical creation, no allocation for directories, reuse of failed slots, occupied quota due to deletion, original OOM, corruption of `chunk_meta_checkpoint` resulting in no partial directories retained, inability to incorrectly revert to the old snapshot when quota reduction is attempted, rejection of journal-only playback, cleanup of iteration handles in case of SPDK AIO enumeration quota failures, and continued read/write operations and rotation of existing data after reaching the upper limit.

`metadata_bench write|load DIRECTORY RECORDS` constructs and persists the data in one process and loads it in another, verifying every record. The 100,000- and 1,000,000-record runs measured resident and peak metadata memory, peak managed memory, RSS, load time and file size. They exercised metadata only. Physical files and spdk blobs at the same count require separate testing. [Acceptance record](../../tests/ut/results/2026-11-17-metadata/README.md) · [Performance results](../../tests/benchmarks/results/2026-11-17-metadata/README.md)

## Next item

In terms of performance, steady-state attribution for cross-Chunk writes was first completed: the throughput decreased by 4.57% in the final five rounds of short runs. No significant changes were observed in the sampled Chunk/IO phase that could explain this difference, so it cannot be claimed that there was no regression. Details and comparisons across rounds can be found in the performance records.

The upper layer is responsible for global ID allocation. After release, calls to GetInfo, Read, and repeated Delete with the old ID will return NotFound. A new Writable Chunk is created with an empty state. Restarting with the same snapshot, bridging journal, and active suffix will yield the same results. When the SPDK fails to decode a physical mapping during startup, the absence of the locator alone cannot prove that the old object has been reclaimed. The corresponding tombstone awaits maintenance repair. Subsequently, proceed according to [Follow-up Plans](chunk-scale-hardening.md)
