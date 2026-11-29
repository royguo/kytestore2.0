# Blob availability and internal scheduling

## What a returning disk proves

The default missing-unit grace is 60 seconds from the first MS-confirmed failure. A reader can request an inspection with the original target and UID. MS probes that binding and publishes eligibility in the group row. A writer ACK and an MS Checkin have different visibility boundaries. A separate reader can verify the new bytes once Checkin publishes them.

```mermaid
sequenceDiagram
    participant W as Original SDK writer
    participant M as MetaServer
    participant C as Original ChunkServer
    participant N as Successor SDK
    W->>C: Append to the active group
    C-->>W: Confirm offset and length
    W->>M: Check in confirmed EOF
    M->>C: Inspect reported binding
    M->>M: Withdraw slot after repeated direct failures
    alt Original writer still owns the lease
        C-->>M: Same UID, healthy writable unit, sufficient readable extent
        M->>M: Restore original binding
        W->>C: Continue at expected offset
    else Lease closer proved an end and a successor acquires the lease
        N->>M: Open for append
        M->>M: Commit new epoch and retire excluded old bindings
        M-->>N: New group at adopted EOF
        M->>C: Conditionally clean up returning old UID
    end
```

A writer that expired cannot resume its frozen group. In the interval between the seal decision and a successor grant, a returning unit may prove its bytes and rejoin the sealed group's read routes. A worker that applied Seal before the grant and reports success after it must still pass the current decision check. In-place repair of a retired binding is rejected. Certified members continue serving the historical extent. [Lease and isolation contract](../publish/metaserver.md#investigating-an-unreachable-unit)

On November 26, 2026, real process tests returned one disk after about 55.2 seconds in each of Replica, EC AW and EC UAW. Each retained the writer, group and local UID, then appended and read back the payload. Separate takeover runs waited for `NotFound` on the original CS. A run with production MS capacity defaults crossed the 64 MiB boundary in one Append and read back both groups byte for byte. The evidence identifies the service binaries, seeds, test doubles used in module suites, and scale simulated by the directory test. [Acceptance results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-26-chunk-return/acceptance.json)

## Remaining Create, Append and PRead boundaries

| Operation | What callers can rely on | Remaining limitation |
|---|---|---|
| Create | MS commits the name and ID together. Loss of a reply can be retried with the same internal operation ID. A second independent Create of a live name receives `AlreadyExists`. | An empty Blob can be created without placement. First writer Open or group activation can fail when distinct eligible nodes are unavailable. After a process restart, Lookup resolves the name's current owner. It cannot prove which caller created it. [Catalog](../../src/metaserver/catalog.cc) · [Placement](../../src/metaserver/groups.cc) |
| Append | Slot receipts cover the returned range. A capacity overrun or unaligned AW write fails before transfer. An ambiguous fanout stops further Appends on that handle. A successor adopts only an end supported by the layout's evidence. | One offline required unit can interrupt the current writer. The grace period gives MS time to inspect it. A writer with an uncertain result needs recovery. Opening a replacement group still needs its full configured width on distinct eligible nodes. A readable historical group can therefore coexist with a blocked new Append. AW accepts whole stripes, so a Blob capacity with a final fraction of a stripe leaves that fraction unusable for Append. [Writer](../../src/sdk/blob_io.cc) · [Frozen quorum](../../src/metaserver/frozen_quorum.cc) |
| PRead | An in-range read normally uses cached routes. Mirrors can change source, formal stripes can decode from D rows, and a partial UAW stripe can use a verified set of tail equations. Exact EOF returns zero. A read starting inside the visible range can finish short at EOF. | New readers need published progress. SDK cooldown and MS-published isolation have distinct lifetimes. Successful local failover alone does not enqueue a fleet-wide investigation. A repeated, deduplicated read-failure hint is a candidate for the background control queue. A single MS check must keep authority over readmission. [Reader](../../src/sdk/blob_reader.cc) · [EOF and refresh](../../src/sdk/blob_pread.cc) · [MS inspection](../../src/metaserver/replica_isolation.cc) |
| Restoring redundancy | A sealed slot with adequate durable sources can move to a new unit after the grace period. Reads can continue while sufficient sources remain. | A lost nonempty UAW redo unit stores a versioned history. Foreground recovery of the visible tail does not recreate that history. MS currently leaves that slot isolated. A future redo reconstruction or tail compaction needs its own evidence and publication rule. [Repair eligibility](../../src/metaserver/replica_health.cc) |

## Current scheduling

| Call or timer | Where it waits today |
|---|---|
| SDK to CS | Native SDK request and shard pools submit to a per-ClientCore native owner. Photon fibers on that owner drive the CS sockets. Synchronous callers wait on a condition variable. User callbacks execute as part of the ordered handle drain. [SDK pools](../../src/sdk/blob_executor.h) · [Handle completion](../../src/sdk/blob_handle.h) · [ClientCore](../../src/client/client_core.cc) |
| SDK to RS and MS | Blob discovery, control requests and map refresh use the native transport. The caller thread can block in connect, socket polling or a shared refresh. A separate SDK thread renews and checks in its writers sequentially. Several slow control calls can delay renewal of unrelated handles. [Directory](../../src/sdk/blob_directory.cc) · [Native transport](../../src/client/native_root_transport.cc) · [Writer maintenance](../../src/sdk/blob_sessions.cc) |
| CS foreground, heartbeat and repair | Disk I/O, heartbeat and repair connections use Photon on the disk owner. A native timer thread signals the owner fibers for maintenance. Metrics export also has a dedicated native worker. [CS host](../../src/service/chunkserver_host.cc) · [MS heartbeat](../../src/client/meta_heartbeat_client.cc) · [Repair topology](../../src/client/meta_repair_topology.cc) · [Timer dispatch](../../src/service/maintenance_scheduler.cc) · [Metrics exporter](../../src/service/metrics_reporter.cc) |
| MS and RS | Both control listeners use bounded native workers. MS has separate native loops for membership, metadata maintenance and physical work. Physical inspections open a temporary Photon context, other CS operations can call the synchronous Chunk SDK. RS has a native readiness loop. [Control listener](../../src/common/control_listener.cc) · [MS loops](../../src/metaserver/metaserver.cc) · [CS inspection](../../src/metaserver/chunk_control.cc) · [RS readiness](../../src/rootserver/rootserver.cc) |
| Metastore | The MySQL provider checks out a connection from a bounded pool. Statement execution, locks and commit can block the worker. [MySQL session](../../src/metastore/mysql/session.cc) |

## Proposed migration

1. Use the existing Photon control stream for RS and MS calls made on a coroutine owner. Give each operation an explicit deadline, cancellation state and trace context. Bind completions to the caller's owner. Keep mutation identities and the submitted/unknown distinction across retries. Native SDK users retain synchronous wrappers.
2. Run lease renewal and periodic MS work as bounded fibers with independent capacity for heartbeat, metadata claims and disk inspection. Coalesce duplicate reports per binding. Replace per-attempt Photon initialization with reusable owner-bound clients. Put the **entire MySQL transaction** on one connection in a bounded blocking-worker pool and resume its waiter on the originating owner.
3. Move SDK handle draining and shard fanout to cooperative waits. Dispatch application callbacks on a bounded completion executor and preserve per-handle order and buffer lifetimes. Convert thread-local deadline and callback state before allowing interleaved fibers on the same thread. Keep CS DMA buffers, SPDK submission and polling on the existing disk owner.

Acceptance tests should stall one control connection and one SQL transaction while other writers renew, stall an application callback while another handle reads, and cancel operations on both sides of submission. Track queue delay, heartbeat lateness, native thread count and callback latency under load. Compare frontend p99 and throughput on the same SPDK AIO workload before changing the default scheduler.
