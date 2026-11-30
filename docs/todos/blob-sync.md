# Lightweight Blob Sync

**Status** Implemented on the Seal experiment branch on 2026-12-01. The earlier device-barrier measurements are retained below. [Current SDK contract](../publish/sdk.md) · [Versioned measurements](../benchmarks/blob-sync.md)

## Publish a readable prefix

A successful `Sync` returns the absolute EOF that MS has published for readers. The data carries the durability provided by the preceding successful Appends. The catalog commit makes the read map recoverable across MS restart. Sync adds no device flush.

```mermaid
sequenceDiagram
    participant W as Writer SDK
    participant CS as ChunkServers
    participant MS as MetaServer
    participant R as Reader SDK
    W->>CS: Append
    CS-->>W: Required write acknowledgements
    W->>MS: Sync writer epoch, confirmed EOF and Group progress
    MS->>MS: Validate writer and commit the readable map and EOF together
    MS-->>W: Published EOF and map version
    R->>MS: Open or refresh the map when reading past cached EOF
    MS-->>R: Committed map including the active tail
    R->>CS: Read the published range
```

- Order Sync behind previously admitted Appends on the handle. Publish only the contiguous prefix confirmed by the write policy. An unresolved Append returns `OutcomeUnknown`. A lost Sync reply can be resolved by retrying the same operation ID and snapshot.
- In the same transaction, validate the live writer epoch and its Group bindings. Publish the changed ranges and their read routes. An EC_UAW partial stripe also needs its protection version, parity prefix, per-unit ends, redo window and digest so a reader can find and verify its bytes.
- Keep the writer lease and the partially filled Group available for the next Append. Enqueue physical Seal only for Groups the writer has finished. Close publishes the final tail and releases the lease. A reader with an older map can fetch the new suffix on its next positive-length read across the cached EOF. Bytes already published must remain readable through a valid route or produce an explicit data error.
- Keep the catalog's published EOF separate from per-unit physical Seal evidence used to select repair sources. Writer takeover must respect the published prefix. If too few sources can serve it, surface the failure and retain the metadata for recovery.

Private Group Sync publishes the active tail and keeps the first used grant bound. A later refill can stage a longer receipt without changing the published EOF or replacing the visible UAW proof. A clean Close releases the writer, returns optional delivery instructions to the SDK, and leaves indexed physical Seal tickets for MS. [Private Group Sync](../../src/sdk/blob_private_groups.cc) · [MS publication](../../src/metaserver/private_groups.cc) · [Reader map](../../src/metaserver/read_map.cc)

### Acceptance

| Failure or transition | Exercise | Required observation |
| --- | --- | --- |
| Publish a partial tail twice, then append | PostgreSQL Blob cluster UT, Replica, EC_AW and EC_UAW | An independent reader sees each published boundary. The active Group ID stays unchanged and has no durable Seal bits. |
| Refill after Sync, then restart MS | MS private Group UT with a partial UAW stripe | The old EOF and old redo proof remain paired until the next publication. |
| Truncate to the published EOF at full capacity, then release the front | MS UT and cluster chaos `resize_restart` | Keeping the same writer is safe at the absolute capacity boundary. FTruncate releases space and the next Append starts at the original EOF. |
| Lost MS reply or stale writer | MS service UT and SDK chaos | Replay returns the original EOF. An obsolete epoch or mismatched receipt cannot expose new bytes. An unresolved Append goes through fencing. |
| All CS processes stop after acknowledging Append | Cluster chaos `sync_missing_disk` | Sync and Stat succeed while all disks are stopped. The cached reader fetches the suffix after restart or resume, and the next Append starts at the published end. |
| Close reply arrives, then the SDK or MS exits | Cluster chaos `lose_writer_after_close` and `restart_after_close` | Restarted MS finds the original tickets. The same UIDs eventually become Sealed. Repair donor bits appear only after MS verifies the units. |
| Only part of a disk batch succeeds, or the target never replies | Chunk Client UT and SDK chaos | An ordinary RPC following a notification receives its own reply. Duplicate Seal leaves the journal sequence unchanged. The SDK can finish Close and each target receives the authorized physical decision. |
| A replica is shorter than the published route | SDK chaos and MS inspection UT | A healthy sibling can serve the data. Two short replicas produce an error with zero valid bytes and separate inspection hints. The hint names the exact disk, UID and physical end. Out-of-range user input, stale bindings and repeated hints cannot create erroneous or duplicate inspection work. |

[Real Blob tests](../../tests/ut/blob_cluster_test.cc) · [MS transaction tests](../../tests/ut/metaserver_private_group_test.cc) · [Chunk RPC tests](../../tests/ut/internal_chunk_client_test.cc) · [SDK chaos](../../tests/chaos/sdk_chaos.cc) · [Cluster chaos](../../tests/chaos/cluster_chaos.py)

## Range changes and background work

The range-publication experiment extends the same acknowledgement boundary to Truncate and FTruncate. On December 1, 2026 the cluster fault campaigns exercised missing, returning and slow disks, loss of the caller after the MS commit and restart of both MS processes. Each trial checks both ends of the retained range, successor bytes at the reused offset and eventual physical absence of the original UIDs. The SDK peer test also drops the owner's resize reply and checks that Close replays the original operation.

At `679dbc6`, the focused cluster run used seed 830317, two fresh clusters and nine faults per cluster.
Each of Replica, EC_AW and EC_UAW saw each fault twice. All 18 trials passed and verified physical removal of
276 original unit bindings. A stopped but connected disk answered its outstanding request after 359–363 ms in the
six slow-disk trials. The restart trials held all seven disks offline through publication, killed the writer SDK,
and restarted both MS processes against the same PostgreSQL catalog. The delay simulates an unresponsive CS
process. Real controller stalls and device power loss require separate hardware qualification.
[Fault campaign](../../tests/chaos/cluster_chaos.py) · [Public SDK assertions](../../tests/chaos/cluster_chaos_client.cc)

The range scheduler currently expands at most four prefix Groups and four suffix Groups per MS maintenance turn. A turn sleeps one second after its transaction. A workload that continuously releases more Groups can accumulate physical space debt while catalog changes still succeed. Measure the oldest pending range alongside free physical space. When a backlog persists, a bounded extra turn can reuse the existing worker and yield at a SQL time budget.

The next experiment should measure claim time, ready-queue age, conditional CS RPC throughput and receipt-transaction cost separately. Ordinary Seals already share disk RPCs and result transactions. Delete work still uses individual disk operations. Batch only independently authorized UID-bound decisions, preserve per-item outcomes, and retry unresolved items without delaying healthy disks. Compare the foreground P95 under a growing and a draining cleanup backlog. [MS range publication](../publish/metaserver.md#range-publication-and-physical-reclamation) · [Measured worker stages](../benchmarks/metaserver.md#range-worker-capacity)

Track time to the first successful PRead after a wave of Close calls as well as foreground Close latency. On eight
SPDK AIO images sharing one block device, two strict runs returned `IoTimeout` on the immediate readback.
All eight CS processes logged a pending SPDK metadata callback during the same interval. Break down waiting for the
SDK connection, CS admission, and device completion before attributing the timeout. Compare with the identical load
on independent devices. [Concurrent writer evidence](../benchmarks/blob-foreground.md#range-worker-sdk)

## Earlier persistence-barrier experiments

| Progress | Observation or decision |
|---|---|
| Measured on the d9baad1 working tree | For 4 KiB writes on 8+3 UAW, the first Sync sent 14 barriers for four nonempty units (P50 4.324 ms). An unchanged repeat sent zero CS requests and still took 3.760 ms. The next Append created 14 Chunks and took 25.790 ms versus 0.699 ms for the following Append. Two loopback clusters shared one virtual block device. |
| Deferred after measurement | Keep the present barriers, MS publication and group rotation. Measure call frequency and pair Sync with its following Append when profiling real clients. |
| Repeated Sync, `23a3552` | Once this handle has obtained a certificate, MS can confirm the same writer and boundary in one read-only transaction. A nonempty Append invalidates the local certificate. The first barrier and recovery from a lost acknowledgement use the full path. [SDK path measurements](../benchmarks/blob-foreground.md#accepted-sdk-paths) |
| First cross-group Sync, experimental `4390079` | When earlier groups lacked Seal receipts, a hint after the transaction woke the existing physical worker at most once per MS per 50 ms. After three rotations, first-Sync P50 fell from 408 to 227 ms and P95 from 932 to 411 ms. Waking on every rotation also increased boundary Append latency. [Experiment and samples](https://github.com/royguo/kytestore2.0/blob/68966c4f5c22b2fe528ac249c21f6613a6b14e0a/docs/benchmarks/blob-foreground.md#sdk-api-paths) |

These measurements cover the device persistence contract. They include the cost of protecting a partial physical page from a later torn write. Measure the current visibility contract separately, including the Append immediately following Sync. [SDK writer experiments](sdk-writers.md#preparing-one-successor-group)
