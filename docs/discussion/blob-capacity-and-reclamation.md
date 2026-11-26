# Blob capacity after deletion and truncation

This assessment covers the Blob SDK, MetaServer and one ChunkServer process per SPDK AIO disk. It distinguishes the address where the next Append starts, the amount of user data the Blob may retain, and the number of clusters a disk can allocate today. Only the last quantity includes data, parity, redo, page and allocation overhead.

Capacity changes are deferred while the Blob Create, Append and PRead paths are being completed. The disk measurements and acceptance cases below are the baseline for resuming that work.

## What works today

| Operation | Current visibility and accounting | Physical effect |
|---|---|---|
| Delete or last unlink | MS hides the Blob and retires its mappings. Unlinking one of several names leaves the Blob alive. A CS logical-delete journal record removes the unit from its live logical totals. | CS maintenance waits for active users of the physical instance, deletes the spdk blob, journals physical deletion and releases the tombstone. A successful Delete RPC acknowledges logical deletion. |
| Tail truncate | MS can lower the absolute EOF and the mapped length of the boundary group. A successor writer can start a new group at that EOF. The current transaction visits every detached suffix group. | Whole detached groups enter deletion. The boundary group's old sealed extents and footer survive, including any inaccessible suffix. Repeated partial-group cuts can accumulate inaccessible physical bytes. |
| Front truncate | MS preserves absolute EOF, keeps the target group and its predecessor, returns their actual retained start, and detaches older whole groups in bounded background batches. Both SDK admission and MS mapping bounds still treat the Blob capacity as an absolute end address. | Detached physical units enter deletion. A front cut within the first group releases zero bytes under this contract. |
| Sealed Chunk trim | MS owns the authoritative page ranges. A CS accepts an exact UID and whole interior payload pages, preserves the final page and keeps the Chunk length. The current MS physical adapter still needs its Trim dispatch. | The SPDK engine zeroes allocated extents. Its test checks unchanged allocator usage, logical totals and journal sequence after Trim. The MS queues direct physical discard only for plain replicas. EC data, parity and redo can protect retained bytes. |

These are separate integration levels. The in-process MS has Delete and both truncate decisions. The public SDK's three entry points currently return `Unsupported` for valid calls. The network MS does not dispatch them. The real CS adapter also lacks live protected-tail inspection and remote inventory. An operation needing a current open tail must obtain writer evidence or complete the existing freeze decision. [SDK entry points](../../src/sdk/blob_client.cc) · [MS namespace](../../src/metaserver/catalog.cc) · [MS lifecycle](../../src/metaserver/lifecycle.cc) · [Physical work adapter](../../src/metaserver/chunk_control.cc) · [SPDK Trim test](../../tests/ut/spdk_chain_test.cc)

### Measured disk accounting

On 2026-11-25 a local Clang/libc++ build ran the production CS on a disposable 64 MiB SPDK AIO image. The allocator reported 63 MiB usable. One thin Chunk had 12 MiB nominal capacity and 4 MiB of appended user data. The test sealed it, trimmed 768 interior payload pages (3,134,976 bytes), read retained bytes on either side, killed and restarted the process, then deleted the Chunk. Each row comes from a fresh CS metrics sample.

| Stage | Live unit EOF sum | Live nominal capacity | Free allocator space |
|---|---:|---:|---:|
| Empty | 0 | 0 | 63 MiB |
| Written and sealed | 4 MiB | 12 MiB | 57 MiB |
| After Trim | 4 MiB | 12 MiB | 57 MiB |
| After process restart | 4 MiB | 12 MiB | 57 MiB |
| After confirmed physical reclamation | 0 | 0 | 63 MiB |

A separate run of the AIO allocation-pressure test reached 7 MiB free on a 63 MiB usable store. A growing multi-batch Append returned `NoSpace` before changing EOF. A confirmed physical deletion allowed a subsequent append, and the test verified the acknowledged data across restarts. These measurements cover one disk. Public Blob quota reuse still requires the integration gates below. [AIO fixture and allocation-pressure test](../../tests/chaos/aio.py)

## Return logical capacity at the metadata decision

Give each Blob a retained-byte limit `L`. Let `F` be its actual first valid absolute offset and `E` its absolute EOF. Charge `E - F` user bytes. A writer may append up to `L - (E - F)` more bytes. On the active handle, use the acknowledged writer end. Other clients see the latest published end. Check ordering, subtraction bounds and overflow of the absolute end. Read ranges and append offsets remain absolute. A mid-Chunk trim leaves this contiguous quota unchanged.

| Full 1 GiB Blob, initially starting at zero | Next append offset | Logical capacity available |
|---|---:|---:|
| Tail truncate commits EOF at 512 MiB | 512 MiB | 512 MiB |
| Front truncate returns an actual first offset of 512 MiB | 1 GiB | 512 MiB. Filling it yields an EOF of 1.5 GiB. |
| Front truncate is requested at 512 MiB in eight full 128 MiB logical groups | 1 GiB | 384 MiB. The target group starts at 512 MiB and its retained predecessor starts at 384 MiB. |
| Front truncate is requested at 512 MiB in a single 1 GiB logical EC group | 1 GiB | Zero. The group still contains readable user data below the requested offset. |

Group length is a Blob mapping property. A 128 MiB physical Chunk does not imply a 128 MiB EC group. If byte-exact front release becomes a requirement, persist a separate first visible byte inside the first retained group and enforce it on every new view. This would change the agreed group-rounded FTruncate contract.

Apply the existing 128 GiB limit to retained bytes if rolling reuse is required. A separate lifetime cap on absolute offsets would eventually require a new Blob. Expose EOF, actual first offset, retained bytes and appendable bytes in Stat. Today `used_size_bytes` is the absolute EOF. Update checks in SDK Append, group placement and rotation, truncate validation, read-map serialization and validation together. On a writer hitting a cached quota boundary, refresh its view once. A successful append on an established view keeps its direct SDK-to-CS path. Persist boundary and map revision in the same MS transaction as the mutation decision. Duplicate requests and additional hard links cannot release capacity twice. [SDK write admission](../../src/sdk/blob_io.cc) · [Group planning](../../src/metaserver/groups.cc) · [Read view validation](../../src/metaserver/read_map.cc) · [Stat contract](../publish/sdk.md)

## Physical headroom and CS interfaces

Use the existing UID-bound `DeleteChunk` for complete retired units, `TrimChunk` for authorized sealed replica ranges, and `FreezeChunk`/`SealChunk` to close a live writer. Keep Blob boundaries and quota decisions in MS. Connect the existing CS Trim RPC and paged inventory to the MS worker. For tail truncation with many successor groups, persist a bounded cleanup cursor tied to the detached group identities or old map generation. A successor can reuse the same absolute offsets immediately, so a later sweep of offsets alone could delete newly appended data. [CS lifecycle](../../src/chunkserver/local_chunk.cc) · [MS work and inventory](../../src/metaserver/maintenance.cc)

| Accounting owner | Fields and units | Sampling and recovery |
|---|---|---|
| CS allocator | Cluster size, usable clusters, free and allocated clusters, in-flight foreground reservations, foreground-allocatable clusters, emergency reserve | Use the live allocator for local admission. Sample once on its owner for metrics and the heartbeat. Publish an unknown or stale sample when the allocator is unavailable. |
| CS directory and reclaim worker | Live unit EOF bytes and nominal capacities, pending tombstone count, reclaimable allocated clusters with known coverage, oldest pending age, completed deletions, retries and actual reclaimed clusters when measurable | Replay the checkpoint and lifecycle journal, then resume physical deletion. Sample allocated clusters per retired spdk blob during normal reclamation or bounded inventory. Thin nominal capacity is an unsafe estimate of reclaimable space. Label estimates separately. |
| CS operations | Trim ranges or bytes processed, allocator units demonstrably released, temporary repair/shadow allocations, data and metadata filesystem headroom where applicable | Aggregate counters off the foreground path. Observe free space for the AIO backing filesystem and the separate journal directory as well as free clusters inside the blobstore. Filesystem space and blobstore space can exhaust independently. |
| MS placement | One latest disk snapshot identified by node, disk, RS session and sample sequence, with receive time | Extend the existing CS-to-MS heartbeat (default 60 seconds). Share the periodic metrics sample (default 30 seconds). Accept a newer full sample for the current session, ignore replays and expire stale capacity for new placements. Disk liveness remains with RS. Use bounded inventory for mismatches and pending deletes. |

The CS currently enforces a 90% default physical stop-writing watermark for Create and user writes. It counts prospective growth and simultaneous reservations. Reaching the watermark also rejects writes with zero estimated growth. It already exports live logical bytes, logical capacities, allocated/free disk bytes, pending deletion count and watermark rejections. CS-to-MS heartbeats currently carry disk identity and the RS session. Placement has no reported foreground capacity. A Prometheus sample alone cannot steer placement. [Admission](../../src/chunkserver/local_chunk.cc) · [Allocator](../../src/chunkserver/spdk_chunk.cc) · [Disk metrics](../../src/service/metrics_encoder.cc) · [Heartbeat](../../src/service/chunkserver_membership.cc)

First use placement on other healthy disks and prioritize actual pending reclamation under pressure. Keep a dedicated physical floor for lifecycle progress and bounded repair staging. If the system must bridge background deletion latency, allow limited use of space between the normal watermark and the protected floor. A disk can grant at most the smallest of its borrowing cap, confirmed outstanding reclaimable allocation not already credited, and real free clusters after in-flight allocations and the protected floor. Charge this budget on the disk before submission. After restart, resume borrowing only after reconciling outstanding credit against current allocations. Trimmed bytes and unverified future reclamation earn no credit. Known zero-growth operations can pass the normal watermark only when all required allocations, including metadata, are covered. Exhaustion still permits an explicit admission failure. A partially submitted distributed append retains its uncertain-outcome semantics.

A boundary EC group may retain most of its physical allocation after a successful truncation. Immediate user credit therefore cannot promise same-disk physical headroom. If repeated cuts leave substantial retained boundary waste, compact selected sealed groups in the background. Copy only the retained bytes into a verified replacement group, publish the replacement with a map-version check, then retire the original units. Bound staging bytes and bandwidth. This also applies when thin provisioning or device discard cannot release an individual allocation cluster.

```mermaid
sequenceDiagram
    participant SDK
    participant MS
    participant CS
    participant Disk as SPDK allocator
    SDK->>MS: Truncate, FTruncate or Delete with mutation identity
    MS->>MS: Commit visibility, quota and cleanup work
    MS-->>SDK: Adopted EOF, actual first offset or deletion
    SDK->>CS: Append on an authorized live group
    CS->>Disk: Admit against current free clusters and reservations
    MS->>CS: Delete retired unit by disk, Chunk ID and UID
    CS->>CS: Journal logical deletion
    CS-->>MS: Logical deletion acknowledged
    CS->>Disk: Reclaim allocated clusters in the background
    CS->>CS: Journal physical deletion and release tombstone
    CS-->>MS: Heartbeat with current allocator snapshot and reclaim backlog
```

## Acceptance before enabling the public APIs

1. Through the public SDK, fill a 1 GiB Blob, tail truncate to 512 MiB, append another 512 MiB and verify exact readback. Repeat for front truncation using the actual returned start, with EOF above the configured capacity and across a writer change. Exercise an unchanged first offset and repeated cycles beyond 128 GiB absolute.
2. Delete a Blob with one name, remove one of multiple names, retry lost mutation replies, and restart MS during reclamation. Validate quota and map identity once per decision. Race suffix cleanup with new groups reusing the old offsets.
3. Test thin and preallocated spdk blobs. Restart CS after logical deletion, after allocator deletion and before physical-delete journaling. Verify eventual allocator recovery and stable logical totals. Verify zeroing an interior range earns zero physical credit.
4. Hold one disk at its write watermark while other disks have room, then exhaust all placements. Check stale or out-of-order disk samples, in-flight reservations, bounded emergency use and metadata-directory ENOSPC. Verify previously acknowledged data remains readable and partially submitted appends report their actual outcome.
5. With EC UAW, cut a boundary group containing live redo, repeat cut/append cycles, record physical debt and validate cold readback. Test compaction under low headroom before enabling it. These capacity scenarios are proposed integration gates.
