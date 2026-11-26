# Chunk metadata checkpoints and foreground I/O

`chunk_meta_checkpoint` saves a view of the Chunk directory at a certain lifecycle chunk_journal_sn. Normal Append and Read operations continue to use the original data pages and SPDK channel on the original Photon owner. The snapshot-assisted thread handles lifecycle metadata, and the data pages are always held by the data path.[Storage Format](../../include/kyte/protocol/metadata_format.h) · [Implementation of Journal](../../src/chunkserver/chunk_journal.cc)

The default interval is 60 seconds, and a period of at least 10 seconds is recommended for regular deployments. The startup parameter `--chunk-meta-checkpoint-interval-us=30000000` sets the period to 30 seconds, taking precedence over the environment variable `KYTE_CHUNK_META_CHECKPOINT_INTERVAL_US`. If there are no new lifecycle records, the check will be skipped and written. Setting it to 0 disables scheduled checks, but notifications will still be sent when the journal reaches a certain size. [Configuration Instructions](server-configuration.md)

## Checkpoint boundary and append locking for chunk_journal_sn

Let the released snapshot end at B. The owner obtains the continuously updated `fdatasync` status within the same coroutine lock as the journal writer. Select C based on the current increment, and copy the read-only FDs of the active segment. After that, the lock can be released. Each lifecycle record occupies an independent 4 KiB block, and subsequent additions and natural segment switches can be performed in parallel with background reads of `(B,C]`. No need to switch the active segment during capture. The writer still assigns chunk_journal_sn serially, confirms direct write and file synchronization, and switches to the physical segment when the segment is full. [Prefix reading](../../src/chunkserver/chunk_journal_reader.cc)

| Work | Foreground resource usage |
|---|---|
| Take the cut-off point | The snapshot coroutine may wait for lifecycle operations that are being synchronized. After obtaining the lock, it only checks the status, fixes the FD and chunk_journal_sn, and registers the current code. |
| Merge and publish | Auxiliary threads read old snapshots and increments, apply state transitions for the same ID based on chunk_journal_sn, and output in ascending order of ID. CRC, snapshot files and directory synchronization, and recovery anchor publishing all occur outside of additional locks. |
| Writable length hint | Auxiliary threads wake up the owner through eventfd. The owner can query a maximum of 256 entries at a time, and the replenishment length is only applied when the ID, Writable, and lifecycle chunk_journal_sn match. The reconstructed entries with the same ID will not contaminate the old lifecycle. The length serves as a recovery prompt, and the data page will still be verified after a restart. |
| Segment switching and recycling | The first batch after segment completion will undertake new segment header synchronization, archive old segments, and switch active files. Retention is managed separately by the maintainer for old files. Shared metadata disks, CPU, and IO bandwidth may still affect tail latency. |

The single incremental update is limited to `min(4 MiB, metadata_byte_limit) / sizeof(JournalRecord)`. In-transit directories are processed in an ordered stream, eliminating the need to copy the entire surviving directory. When truncating an incremental update, notify the scheduler after completion. The default interval is 60 seconds. Setting it to 0 allows snapshots to be triggered even after completing a full segment. When the number of unsnapped records reaches 32 segments, or when there are 32 segments that can be cleaned up and archived, new Create, Seal, and Delete operations will return Busy before causing physical side effects, allowing retries. States that have already been entered, such as submission, repair, and recycling, can still be progressed. This is a backpressure applied to new requests based on historical backlog and should not be considered a hard limit on disk bytes. [Snapshot merging](../../src/chunkserver/photon_chunk_meta_checkpoint.cc) · [Configuration](server-configuration.md)

129 thinly allocated chunks were created on the 512 MiB `/data00` SPDK AIO image. Metrics from the latest release were collected. The wait time for acquiring a lock was 0 µs (microseconds), the lock duration was 2 µs, and the construction and release outside the lock took 6.607 ms. This is a real-world measurement and cannot serve as an upper limit for lock duration. Additionally, a 900 ms delay was introduced before checkpoint release. During this period, Create, Read, Append, and PWrite operations were completed concurrently. After restarting, the read results were consistent. [This observation](../../tests/experiments/results/2026-11-19-chunk-header.json)

## Checkpointed lengths and recovery scans

The cutoff chunk_journal_sn fixes the directory’s lifecycle state. Each Writable record’s `length` is the **logical EOF of completed writes** observed by the owner during checkpoint construction. Records may be sampled at different times. Append updates memory after data I/O completes and writes no lifecycle journal record. A new checkpoint generation is published only after the lifecycle chunk_journal_sn advances. Continuous appends alone can therefore leave an older EOF on disk for several checkpoint intervals. Replay restores IDs, instance generations and states. Recovery then uses physical evidence to establish the Writable length. [Cutoff capture](../../src/chunkserver/chunk_journal.cc) · [Length sampling](../../src/chunkserver/local_kv.cc)

By default, snapshots are checked every 60 seconds. The value can be adjusted using `--chunk-meta-checkpoint-interval-us`. During the Append process, the persisted data may be older than one cycle.

| Scenario | Current recovery decision |
|---|---|
| Writable and Sealed | Read the permanent header page first, verify the CRC32C, and create the identity and options. The header page for the thinly allocated Chunk also occupies the first cluster. |
| Write Sequence Numbers of Two Adjacent Valid Pages During Scanning Decrease | Persistent storage `broken_readonly`. The readable prefix ends at the starting point of the reverse-order page. Equality is allowed across IO batches. |
| Valid Seal Footer Present | Verification and Sealed Conversion Completed, Then Service Released |
| No Footer Present, H Greater Than 0 | Locate the page that contains the last byte of H, namely `(H-1)/4082`. If the physical range becomes too small, then the process will continue to the last remaining page. If there’s an earlier page available, read from that page to verify the sequence number of the pages after the snapshot ends. When H is 0, the reading starts from the 1st physical page (the first data slot). |
| CRC-Valid Data Pages | Continuing on the full page, the short page ends at `page_index * 4082 + valid_bytes`. Encoding pages with all payloads being zero still count as data. |
| Encountered Physically All-Zero Pages or Reached End | An all-zero page sets EOF at its logical start. At the physical end, use the verified length. The Chunk stays Writable and sets TailRolledBack if EOF moved backward. |
| Non-Zero Page CRC, Identity, or Encoding Failed During Scanning | Persistent storage `broken_readonly` retains the verification entry for corrupted data pages. When the permanent header page or physical mapping identity does not match, `broken_not_available` is used. After retries for IO errors are exhausted, it is marked as read-only. |

Multiple Chunks are processed in parallel on the same Photon owner using bounded coroutines. Each Chunk is verified sequentially, starting from two pages, with subsequent operations using batch read operations. Physical pages after the zero pages are cleared are not affected by this process. Old suffixes may still retain data with valid CRC at the same address, and upper-level processes are responsible for reconciling the content between replicas.[Recovery Implementation](../../include/kyte/chunk_recovery.h)

## Comparison of historical designs

The following values come from isolation experiments before switching to forward recovery, including samples where Writable Trim was allowed at that time.

Here, the user writes are converged to Append, and PWrite is left for internal debugging of the startup behavior. Experiments construct samples using real Create, Append, Trim, Seal, and Read RPC calls. All user data is written using Append. For each sample, the logical EOF hint H for each Chunk is read from the published `chunk_meta_checkpoint` file, and then the process continues to append data and terminate forcibly. Each round starts from the same image and metadata, and Read operations are verified using independently generated byte strings. The device is an ext4 ordinary file on `/data00`, and the writable data FD of SPDK AIO is confirmed to use O_DIRECT at each startup, with the target device being virtio `/dev/vdb`.

At that time, production comparison was carried out using reverse tail checking. Four paths were compared during isolation construction. All paths retained the empty Chunk header verification, Seal footer recovery, handling of device read failures, and conservative recovery in case of page invalidation. For the correct length indication, the starting point was `(H-1)/4090`. The verification included the old tail pages of H to identify additional content within the same page.

| Experimental path | Stop condition and requirements for reopening writes |
|---|---|
| Reverse | Search from the physical end of the pre-allocated spdk blob or the highest allocated position of the thin allocation, and compare with the production data to check the number of pages read. |
| Bounded forward | When the number of pages reaching the physical upper limit does not exceed one batch of 64 pages, read this section and verify that the remaining pages are all zero after checking the candidate EOF. If any breaks, invalidations, or a larger range are detected, proceed using the existing reverse path. |
| Only forward probe | Starting from the prompt page, up to two pages are taken at a time, and subsequently up to 64 pages at a time. The extension ends when the first short page, empty page, or verification failure is encountered. Append is opened based on the obtained EOF. This path is specifically used to check for the risk of old data becoming visible again. |
| Prefix | And the EOF is the same as the forward selection. Before opening Append, initiate `spdk_blob_io_write_zeroes` for the data slots until the known physical upper bound, and flush them, reserving a dedicated footer slot. Here, the measurement refers to the logical amount of zeros written for a specific cleanup implementation. |

### Recovery cost

The capacity is 128 MiB for each. Each row also has an empty thin allocation object used to trigger snapshots, contributing 0 times data page reads. The read volume within the table is calculated based on individual Chunk units, and the time taken is the median of the recovery phase for the entire Chunk group. The four experimental modes are rotated in sequence, with each mode running four rounds. Each configuration also runs one additional round of unmodified production binary. Image replication, strong kill before creation, and full byte comparison after restart are all conducted outside of the timing scope.

| Sample (H → EOF before forced termination) | Chunk count | Pages read in reverse / bounded / forward-only scans (4 KiB each) | Logical bytes zeroed per Chunk during tail cleanup | Recovery time (ms), reverse / bounded / forward-only / forward with tail clearing |
|---|---:|---:|---:|---:|
| Pre-allocated empty | 2 | 1 / 1 / 1 | 0 KiB | 1.1 / 1.4 / 1.7 / 1.4 |
| Thin allocation empty | 2 | 0 / 0 / 0 | 0 KiB | 0.8 / 0.9 / 0.7 / 0.7 |
| Pre-allocate 0 → 32 KiB | 2 | 33,025 / 33,025 / 68 | 128.96 MiB | 1,203.6 / 1,202.1 / 3.4 / 1,203.7 |
| Pre-allocate 32 → 33 KiB | 2 | 33,024 / 33,024 / 3 | 128.96 MiB | 1,214.4 / 1,205.4 / 2.6 / 1,213.1 |
| Pre-allocate 1 → 9 MiB | 2 | 30,720 / 30,720 / 2,115 | 119.98 MiB | 1,119.0 / 1,114.7 / 53.6 / 1,203.5 |
| Pre-allocate 127 MiB → Increase by 1 KiB | 1 | 512 / 512 / 3 | 1.81 MiB | 5.4 / 5.6 / 1.4 / 5.0 |
| Pre-allocate 0 → 127 MiB | 1 | 513 / 513 / 32,580 | 1.81 MiB | 5.5 / 6.2 / 507.6 / 514.8 |
| Thin allocation of 32 → 33 KiB | 2 | 256 / 256 / 2 | 988 KiB | 6.1 / 5.9 / 1.7 / 5.8 |
| Thin allocation for the 250th → 251st full page | 2 | 64 / 7 / 7 | 20 KiB | 2.4 / 1.6 / 2.3 / 5.5 |
| Thin allocation for empty size groups | 256 | 0 / 0 / 0 | 0 KiB | 58.1 / 51.3 / 64.2 / 62.1 |

From the creation process to discovering the RPC listening and confirming O_DIRECT, the median time for increasing the pre-allocated Chunk size from 32 KiB to 33 KiB was 1,452 ms (reverse direction), 250 ms (only forward direction), and 1,456 ms (open after clearing the tail). The read volume for the reverse recovery data with 256 empty thinly allocated Chunks plus one sentinel was zero. Directory scanning still took 58.1 ms, and the time from the process to listening was 428 ms. The page count excludes the reading of spdk blob metadata, checkpoints, and journal itself. The time from the process to listening includes these initialization tasks.

Based on 8 TB per disk, Chunk size of 128 MiB, and spdk blobs rounded to clusters of 1 MiB, it is estimated that each pre-allocated object occupies 129 MiB. Ignoring Blobstore metadata and reserved space, this allows for approximately 59,142 objects. If all objects are healthy empty ones, the current data page size would be about 231 MiB. If all objects are small non-empty ones, increasing from 32 KiB to 33 KiB, the current reverse read would be about 7.276 TiB. The experimental forward read would be only about 693 MiB, and the logical write zero for clearing the tail after forward would be about 7.274 TiB. The cost per Chunk type on the business disk should be multiplied by the actual number and then added together. Assuming an effective scanning bandwidth of 1 GiB/s, 7.276 TiB of scanning would take about 2 hours and 4 minutes. The total estimated time also includes the time required for opening and verifying each object.

### Recovery correctness

| Disk state or next action after a forced stop | Observation |
|---|---|
| 4 pages of data, with H being 4,090 bytes. The first data page after H is Writable Trimmed or offline cleared | Both reverse and bounded forward scenarios recover EOF 16,360. Reading intermediate missing pages returns `CrcFailed`, but the remaining 8,180 bytes can still be read byte by byte. Both consecutive prefix paths select EOF 4,090, and out-of-bounds reads return `ReadPastEnd`. The new EOF is consistent with H, and both zero-hole samples have only the `Recovered` marker. |
| Thin allocation, with H at the end of the 250th full page. There are still three intact pages of data within the same allocated cluster | The first page after H has been offline and cleared. After reading 7 pages in a bounded forward direction, a void was found, but there were still valid pages. Reverting to the reverse direction and reading 64 pages, the correct recovery reached 1,038,860 bytes. Only 1,022,500 bytes were read in the forward direction. |
| Single-bit errors occur at the same location, or the old short pages with correct CRC are replaced | Reverse recovery retains the later pages. When a bad page is encountered, the return values are `CrcFailed` and `InvalidPage`. Subsequently, the Chunk returns `ChunkBroken`. The consecutive prefix paths are set to EOF 4,090 and 4,154, respectively. |
| H refers to lost pages, or the last added data page with corrupted CRC | The former decreased from 8,180 to 4,090, and the latter decreased from the written 16,360 to 12,270. Both have `TailRolledBack`. When the unique data page of the pre-allocated Chunk and the EMPTY evidence are lost simultaneously, `ChunkBroken` is returned. |
| The Seal footer of empty or non-empty Chunks has been written to disk, and the ending Seal journal records are lost | Both Chunks are restored to Sealed state according to the footer, with correct length and seal time. Subsequent Append operations return `ChunkSealed`. |
| Data corruption occurs before the valid page | Each algorithm found EOF 16,360. When reading the missing pages, `CrcFailed` was returned, indicating that the restart of the end-of-file check and full data verification covered different ranges. |
| The first three pages are appended, and a forced kill occurs during the waiting for the first batch of data pages to be flushed | Before the forced kill, the GetInfo operation still reported EOF 0. The production comparison and the four experimental modes all recovered 4,090 bytes as the first valid page. Completing the missing parts from this position, after the second forced kill and restart, the full comparison showed consistency of 12,270 bytes. This unconfirmed request allows for partial visibility. |
| Stop at page 4,090 based on the first empty page, and add a whole new valid page, followed by another forced kill | Empty spaces were created using Writable Trim and offline page eviction, both of which were successfully replicated. Only the forward recovery to 16,360 was performed, while Read returned the 8,180 bytes that were discarded previously. The version that cleared the end and was flushed was restored to the expected 8,180, and out-of-bounds reads returned `ReadPastEnd`. |
| First, the old end page is lost. After rolling back to the EOF, the new content is successfully appended. Then, in the down-time image, the same position is restored to the previous complete old page. | The current production binary and the four experimental paths both return success with 4,090 bytes of old content. Each pattern is compared with a replica that has no old pages replaced, and all can read back the latest 8,180 bytes. |

The last item involves the same Chunk lifecycle, the same page index, and the same valid length. The current page CRC binding format, Chunk ID, page index, and page content are both valid for both versions. Neither reverse nor forward scanning can determine which write operation is more recent. This experiment uses offline pages to replace the testability. The probability of such regression occurring after a physical SSD loses power has not been tested. [Definition of data page CRC](../../include/kyte/protocol/chunk_format.h) · [Experimental-driven](../../tests/experiments/append_recovery.py) · [Round-by-round Results](../../tests/experiments/results/2026-11-19-append-recovery.json)

### Implications for a single node

1. Users can simply append new data. Internal PWrite operations will only use verified authoritative copies to repair data within the existing logical length, thereby preserving the current layout of data pages. If Writable Trim is allowed, recovery processes must ensure that healthy pages after the deleted data are retained. Even if only physical Trim is allowed on Sealed data, it’s still possible for media page loss to occur, resulting in the same layout being preserved.
2. Keep the existing fast paths for Health EMPTY and Sealed. For thin allocation, if the allocated upper bound from H to spdk blob is very short, it can be read in one go. For non-EMPTY pre-allocated Chunks, H will still prompt. If startup time becomes a bottleneck, prioritize evaluating a writeable upper bound of several MiB at a time, which can be persisted before cross-region data writing. During recovery, only need to search from this upper bound to the end. This will add a persistence overhead for cross-region Append operations, which needs to be measured separately.
3. For Chunks that have been confirmed to have length backtracking, the simplest protection is to stop adding data to the old Chunk and isolate it, then rebuild it into the new Chunk ID using a trusted replica. Other Chunks can continue to serve requests. If the business requires writing different new bytes at the original ID and page index, a version or content digest independent of that page is required. Simply writing EOF back to the snapshot or recalculating the CRC within the page cannot ensure the integrity of the old page at the same address.

Upon recurrence, `release_build` refers to the Release build that enables Photon and SPDK, while `chaos_binary` refers to the fault injection build of the same source code version. The experimental build directory must be a new directory. The script will create a private test image in the given `/data00` directory.

```bash
python3 tests/experiments/build_io_variant.py --reference-build "$release_build" \
  --output "$experiment_build" --append-recovery --target kytestore_chunkserver
python3 tests/experiments/append_recovery.py --control "$release_build/kytestore_chunkserver" \
  --variant "$experiment_build/build/kytestore_chunkserver" --chaos "$chaos_binary" \
  --rounds 4 --data-dir /data00/tmp --output "$result_json"
```

## Publication, crash recovery and fallback

The snapshot first syncs the files, publishes the non-overwriteable `chunk_meta_checkpoint.<generation>`, and syncs the directories. Subsequently, it syncs the 4 KiB temporary anchor point, renames it to `chunk_meta_checkpoint.head`, and syncs the directories once again. The anchor point includes information about the disk identity, CRC values, as well as details regarding the current and previous generations of objects, along with the deadline for chunk_journal_sn. The beginning of the V13 journal record indicates the start of the segment. V13 snapshots are 256 bytes in size. Offset 16 stores the upper limit of readable data (UINT64_MAX is used to represent this value). The flags at offset 56 include information about the stage, health status, intention for recovery checks, creation options, and physical namespace details. Starting from offset 64, the snapshot stores information about the target object, bad page regions, and unresolved write proofs. The memory modification count for KV slots starts at 1 during loading. Production snapshots are strictly ordered by ID. [Recovery process](lifecycle-recovery.md)

| Durable state at restart | Handling |
|---|---|
| New snapshots have been written, but the head still points to the old generation | Revert from the old generation to the end of the journal. Snapshot files that have not been released cannot determine the recovery starting point. |
| The head has been pointed to the new generation | Verify this generation. Continuously replay the records after C, across any number of reserved segments. |
| The latest snapshot body is damaged or missing. | Rebuild using the predecessor specified by head and all subsequent required log segments. The startup will be aborted if CRC, identity, chunk_journal_sn continuity, or archiving chain verification fails. |
| Metadata quota, memory, or IO errors. | Directly return the corresponding error. Confirmed old anchors and rollback history remain on the disk. |

Only the archives with end chunk_journal_sn less than or equal to the previous generation's deadline, as well as the identifiable snapshot bodies that precede the previous generation, will be deleted. If the head file itself is damaged, a report error will be triggered. If the head is missing, it must be able to be continuously replayed from chunk_journal_sn 0. The restoration and construction share the same state transition verification. The Deleted operation must match the original Delete chunk_journal_sn. The ordinary Create operation starts from an empty Writable, while the Install operation starts from an empty directory and publishes a Sealed copy that has been fully verified.[Implementation](../../src/chunkserver/chunk_journal.cc) · [Concurrency and rollback UT](../../tests/ut/journal_rotation_test.cc)

## Measurements

The same C Client, independent `/data00` SPDK AIO image, and the same mixed load were used before and after the transformation. Additionally, a real merge was triggered on the existing large directory using the metadata benchmark, and the snapshot and replay results were verified individually. For original observations, binary summaries, run commands, and measurement boundaries, see [Round-by-round Results](../../tests/experiments/results/2026-11-19-journal-cutover.json).

Each group of old and new processes runs four rounds, with each round lasting 10 seconds, in a alternating sequence. Two data streams continuously alternate between writing and reading back, with each round processing 16,360 user bytes. The other stream creates, seals, and deletes a Chunk every approximately 200 ms. The median of the statistics for each round is shown in the table. P99 values are measured by clients, and the end-to-end time includes local TCP. The captured gauge is the last valid release in each round.

| Scenario or metric | Before | After |
|---|---:|---:|
| When checking every 100 ms, the snapshot captures locks. | 12.766 ms | 2 µs |
| When checking every 100 ms, the actual number of releases per round. | 53 | 79.5 |
| When checking every 100 ms, the total number of RPCs for reading and writing per second. | 2,958 | 2,530 |
| When checking every 100 ms, P99 values for Read / PWrite. | 1.767 / 1.741 ms | 1.859 / 1.961 ms |
| When checking every 100 ms, P99 values for Create / Seal / Delete. | 7.427 / 7.983 / 16.022 ms | 7.091 / 7.738 / 6.579 ms |
| Disabling periodic snapshots, total RPCs per read/write | 2,737 | 3,022 |
| Disabling periodic snapshots, Read/PWrite P99 | 1.705 / 1.821 ms | 1.729 / 1.729 ms |
| Creating 512 real spdk blobs with 32 connections, segmenting 32 records, Create/s | 306 | 402 |

Under high-frequency snapshots, the median throughput decreased by 14.5%. The corresponding values for the four rounds were −17.1%, −12.0%, −19.8%, and +36.8%, respectively. After disabling periodic snapshots, the median throughput increased by 10.4%. In the high-frequency group, the average backend read/write time changed from 200/309 µs to 208/315 µs. The peak values of data IO wait queues were zero for all rounds, with the peak values in transit being two. The snapshot release frequency, disk IO, and host machine fluctuations all affect the interpretation. Current measurements cannot quantify each factor separately. A total of 223,408 readbacks were performed over 16 rounds. The creation of 512 real spdk blobs was tested in both new and old rounds. After each round of strong termination, 512 IDs, capacities, statuses, and continuous chunk_journal_sn were fully checked. Additionally, three data samples were successfully verified.

The ordered metadata fixture ran three times on one mount. Each record started Writable. The owner sampled lengths in the production default batches of 256 while journal direct writes and fdatasyncs used the same device. At 100,000 entries median checkpoint time was 89.6 ms, during which 37 lifecycle appends completed. At one million entries it took 736.8 ms and 404 appends completed. The capture lock was held for 1 µs and owner CPU time was 47.2 ms. At one million entries the median peak of process-managed memory was 139.5 MiB, including setup and validation. The experiment exercised only the metadata path. [Benchmark implementation](../../tests/benchmarks/metadata_bench.cc)

The snapshot write thread has a fixed delay of 900 ms. The time taken for Create with the same seed before the modification was 909.62 and 910.69 ms. After the modification, the read operations were successful within 5.16 and 4.42 ms respectively. At that time, the head was still the old one. The timing includes parallel reading and verification, providing an upper bound for the arrival of responses. Two strong kills were performed before and after the release, with the deadline for chunk_journal_sn being 3 and 4 respectively. The foreground has been confirmed to 14. After restarting, the 32,768 bytes of capacity, Seal status, 8,500 bytes of data, and other confirmed IDs were checked.

## Historical baseline on the same revision before the change

On the exclusive SPDK AIO image in `/data00`, four rounds of comparisons were conducted using the same Release service with the C Client, with alternating execution orders. Each sampling period lasted 10 seconds. The control group did not use scheduled snapshots, while the stress group checked every 100 ms, with 16 records per batch. The default interval for the production group was 60 seconds. The pure data group alternated between PWrite and ReadInto at a fixed position within a single Chunk, verifying 16,360 user bytes per record. The mixed group used two data threads and two Chunks, creating, sealing, and deleting a new Chunk every approximately 200 ms. When the configuration was disabled, the base chunk_journal_sn for each round of journaling was 0.[Running scripts](../../tests/experiments/chunk_meta_checkpoint.py)

The following table shows the median of four-round statistics. The arrow on the left side indicates the closed cycle snapshot, while the right side indicates 100 ms. The data for RPC/s, total Read, and PWrite, with P99 measured in ms.

| Payload and metadata location | Data RPCs/s | Read P99 | PWrite P99 | Create P99 |
|---|---:|---:|---:|---:|
| Hybrid, same mount point | 2,577 → 2,931 | 1.868 → 1.728 | 1.915 → 1.752 | 6.788 → 7.191 |
| Hybrid, metadata is stored on another object block device | 2,795 → 2,639 | 1.711 → 1.877 | 1.761 → 1.855 | 6.448 → 6.446 |
| Pure data, same mount point | 1,471 → 1,528 | 1.242 → 1.258 | 1.384 → 1.383 | — |

The hybrid group on the same disk actually releases 49–56 snapshots each time. In three out of four rounds, direct lock contention was observed during journal operations, with the longest wait time ranging from 11.34–14.22 ms. Another round did not show any overlap. In each round, there were only 47 Create operations, and the Create P99 value approached the maximum value of that round. The pure data group released a unique snapshot only once before timing, and in the subsequent four rounds, only empty checks were performed. The partition group stores metadata in `/dev/vda1`, while data is still located in `/dev/vdb`. The throughput of the four rounds varied from -14.2% to +13.4%. The backend topology of the host is unknown. The cross-version hybrid load decreased by 18.35% previously, but this reduction was not replicated in the same-disck comparison of the same version. There is no evidence to estimate the loss due to the default production cycle. [Historical cross-version experiments](../../tests/chaos/results/2026-11-19-maintenance-jobs/summary.json)

In all 24 measurements, the peak queue length for data IO slots on the application side was 0. The peak latencies for pure data and mixed workloads were 1 and 2, respectively. When high-frequency snapshots were enabled for the mixed workload on the same disk, the average time for SPDK submissions to the callback changed from 203 µs for reading and 322 µs for writing to 184 µs for reading and 299 µs for writing. This interval includes both the backend IO and the time it takes for the owner to complete observation. The contribution of device contention to throughput still needs to be measured separately when the host storage conditions are controlled.

In the two rounds of SPDK AIO chaos testing, the snapshot write thread was individually delayed by 900 ms. At the same time, Create operations were performed, and Read, Append, PWrite, and re-read checks were executed on healthy Chunk objects. The total data operations in both rounds were 4.44 ms and 4.33 ms, respectively. The foreground Create operations took 909.62 ms and 910.69 ms. In each round, there was exactly one lifecycle append operation that directly waited for the journal lock, with measured times of 905.28 ms and 906.09 ms. After restarting in both rounds, each byte was successfully verified.

An independent system call tracking captured a full segment rotation. The snapshot thread writes to temporary files, synchronizes files, publishes the file name, and synchronizes directories. The journal thread writes to the new segment header and synchronizes files, archives the old segment and then synchronizes directories. After switching to the active segment, the directories are synchronized again. Within the long lock range of one rotation, there were actually two file synchronizations and three directory synchronizations. Subsequently, a forced kill was performed and the system restarted. All confirmed Chunk data and IDs created across the rotation were verified to be valid.

## Historical baseline for software overhead on 16 KiB physical I/O

Independent runs of fio and ChunkServer, both using QD1, performed write and read operations strictly in alternating order at the same allocated location in their respective files, with four physical pages per operation. fio utilized libaio and O_DIRECT, with 5,000 read and write operations per round. ChunkServer used local TCP, C Client, SPDK AIO, and disabled periodic snapshots. It recorded 30,312 read and write operations per operation, with verification performed for each operation. Each RPC had exactly one backend IO sample. For operations that require persistent confirmation per operation, refer to fio's O_DSYNC and fdatasync functions. [Regular IO size, queue depth, and synchronous write baseline](../../tests/benchmarks/results/2026-11-19-local-fio/README.md)

The median of the four round statistics per cell, measured in µs. The external timing of the C API includes the Python call boundary, and the byte comparison after reading back is not included in the timing. The server counts from the read to the request header until the response is sent, while the backend counts from submitting SPDK to receiving the completion callback from the owner.

| Measurement interval | Read | In-place write |
|---|---:|---:|
| fio Fixed address, average/P99 | 297.4 / 614.4 | 450.4 / 770.0 |
| C API End-to-end, average/P99 | 614.0 / 1,241.7 | 735.4 / 1,383.6 |
| Server-side request average | 252.2 | 372.5 |
| SPDK submission to callback average | 237.2 | 352.7 |
| Average of the same batch of RPCs within the server, outside the backend interval | 14.2 | 18.2 |
| Average of the same batch of RPCs outside the server request interval | 358.8 | 357.6 |

In the last two lines, the difference between the means of the same round and the same batch of requests is calculated first, and then the median of four rounds is taken. Both sets of IO engines use independent files, and the completion latency of fio does not equal the internal interval of SPDK. There is still room for measurable improvement in the end-to-end overhead of this load. In the next optimization, it is advisable to first separate the interval of approximately 0.36 ms using the existing `bridge_wait`, `queue_wait`, `caller_resume`, `send`, and response phase metrics. Only after that can we decide whether to adjust the client wake-up or RPC sending and receiving. [Client-side timing definition](../../include/kytestore/client/metrics.h) · [Data and system call order per round, as well as fault injection results](../../tests/experiments/results/2026-11-19-chunk-meta-checkpoint.json)
