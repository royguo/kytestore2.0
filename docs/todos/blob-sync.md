# Lightweight Blob Sync

**Status** Proposed for review on 2026-11-30. The implementation at `ad8343e` still provides a device persistence barrier. [Current SDK contract](../publish/sdk.md) · [Versioned measurements](../benchmarks/blob-sync.md)

## Publish a readable prefix

Under the proposal, a successful `Sync` returns the absolute EOF that MS has published for readers. The data carries the durability provided by the preceding successful Appends. The catalog commit makes the read map recoverable across MS restart. Sync adds no device flush.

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

The default private Group path currently flushes the affected units, publishes the tail as a finished Group and consumes its grant. Keeping the tail active requires updating that publication path as well as removing the foreground flush and historical Seal checks. The public C and C++ contracts and the MS result currently named `DurableEnd` need to describe the published EOF when the change ships. [Private Group Sync](../../src/sdk/blob_private_groups.cc) · [MS publication](../../src/metaserver/private_groups.cc) · [Reader map](../../src/metaserver/read_map.cc)

### Acceptance

Pause the physical Seal worker. For Replica, EC_AW and EC_UAW, verify that one healthy Sync sends one MS RPC and zero CS RPCs of its own. Read the published bytes through both a new reader and an existing reader crossing its cached EOF. Run these checks over multiple Groups and a partial UAW stripe. Append again to a partially filled Group and verify both prefixes. Repeat with a lost MS reply, a stale writer epoch and an ambiguous Append. Check that only an authorized writer advances the visible EOF and that no publication creates physical Seal evidence.

## Earlier persistence-barrier experiments

| Progress | Observation or decision |
|---|---|
| Measured on the d9baad1 working tree | For 4 KiB writes on 8+3 UAW, the first Sync sent 14 barriers for four nonempty units (P50 4.324 ms). An unchanged repeat sent zero CS requests and still took 3.760 ms. The next Append created 14 Chunks and took 25.790 ms versus 0.699 ms for the following Append. Two loopback clusters shared one virtual block device. |
| Deferred after measurement | Keep the present barriers, MS publication and group rotation. Measure call frequency and pair Sync with its following Append when profiling real clients. |
| Repeated Sync, `23a3552` | Once this handle has obtained a certificate, MS can confirm the same writer and boundary in one read-only transaction. A nonempty Append invalidates the local certificate. The first barrier and recovery from a lost acknowledgement use the full path. [SDK path measurements](../benchmarks/blob-foreground.md#accepted-sdk-paths) |
| First cross-group Sync, experimental `4390079` | When earlier groups lacked Seal receipts, a hint after the transaction woke the existing physical worker at most once per MS per 50 ms. After three rotations, first-Sync P50 fell from 408 to 227 ms and P95 from 932 to 411 ms. Waking on every rotation also increased boundary Append latency. [Experiment and samples](https://github.com/royguo/kytestore2.0/blob/68966c4f5c22b2fe528ac249c21f6613a6b14e0a/docs/benchmarks/blob-foreground.md#sdk-api-paths) |

These measurements cover the device persistence contract. They include the cost of protecting a partial physical page from a later torn write. Measure the proposed visibility contract separately, including the Append immediately following Sync. [SDK writer experiments](sdk-writers.md#preparing-one-successor-group)
