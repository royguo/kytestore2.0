# MetaServer background work ownership

Review of the Close, Sync and range-publication changes merged at `e0e7cff` on 2026-12-01. A logical Blob decision becomes visible when its catalog transaction commits. MS owns the follow-up work for physical changes. A client may disappear immediately after publication.

## Source tree and owners

```text
include/kyte/meta/
  maintenance.h           ReplicaWork, WorkTicket, WorkEvidence: durable decisions and proof types
  store.h                 Transaction, TaskRecord, GroupRecord: transactional catalog contract
src/metaserver/
  metaserver.cc           MetaServer: membership, catalog maintenance, physical worker and GC lifetimes
  lifecycle.cc, resize.cc Service: publish decisions, retire Groups and enqueue their physical work
  work_claim.{h,cc}       Service::ClaimReady (leases), WorkClaimWindow (local RPC selection)
  physical_worker.{h,cc}  PhysicalWorker: coordinator, bounded execution lanes and completion handoff
  chunk_control.cc        ChunkControl: resolve the bound disk, issue RPCs and return observations
  maintenance.cc          Service: dispatch actions, validate general results, advance or retry work
  seal_receipts.cc        Service::ReportResults: bulk ordinary Seal results and per-ticket fallback
  lease_closer.cc         Service: writer takeover, frozen extent and quorum decisions
  frozen_quorum.cc        FrozenQuorum: evaluate frozen evidence against layout and acknowledgement rules
  placement.cc            PlacementPolicy: choose eligible disks from a supplied topology
  replica_health.cc       ReplicaHealthPolicy: evaluate readable and replaceable slot sets
  replica_isolation.cc    Service: inspection, quarantine and spare selection
  replicas.cc             Service: report, authorize and adopt a repaired replica
  metadata_gc.cc          MetadataGc: collect eligible catalog records with its own budget
  sql/store.cc            SqlMetadataStore: pool selection, transaction isolation and row locks
```

The standalone host starts separate membership, catalog maintenance, physical work and GC threads. Catalog maintenance expires sessions and expands released mappings into work. The physical coordinator leases work and collects results. By default there are 16 execution lanes per MS, at most two outstanding packets per disk per coordinator, 32 ordinary Seals per disk packet and 256 tickets per claim. GC removes eligible catalog records after their dependencies clear. These jobs have different progress conditions. Placement, replica-health and quorum calculations already take explicit inputs and can run without the scheduler or a database. [Host loops](../../src/metaserver/metaserver.cc) · [Service options](../../include/kyte/meta/service.h) · [Disk batch limit](../../include/kytestore/protocol/disk_seal.h) · [GC](../../src/metaserver/metadata_gc.cc)

## One physical Seal

```mermaid
sequenceDiagram
    participant SDK
    participant MS as MS Service
    participant DB as Catalog
    participant W as PhysicalWorker
    participant CS as ChunkServer
    SDK->>MS: Close writer
    MS->>DB: Commit Blob decision and work for each affected slot
    MS-->>SDK: Published EOF and optional delivery hints
    opt SDK can reach the disk within its delivery budget
        SDK--)CS: Best-effort Seal notification
    end
    W->>DB: Claim due tickets and commit generation and expiry
    W->>CS: Execute a UID-bound Seal or same-disk Seal batch
    CS-->>W: Individual proof or per-slot success bitmap
    W->>DB: Validate ticket, decision revision and binding
    alt Confirmed and still current
        W->>DB: Commit Group update, ticket completion and Ready-key removal
    else Missing proof or lost worker
        Note over W,DB: Unfinished current tickets remain eligible for retry
    end
```

The claim takes exclusive task locks and shared Group locks after scanning the due index with `SKIP LOCKED`. Disk I/O starts after commit. Each claim generation fences late results. A packet exists only in one coordinator's memory. Each slot keeps its own durable ticket, including when several share one RPC or transaction. A missing Seal bitmap bit goes through individual execution on a later claim. [Claim transaction](../../src/metaserver/work_claim.cc) · [Worker](../../src/metaserver/physical_worker.cc) · [Receipt validation](../../src/metaserver/seal_receipts.cc)

## Findings and order of work

### Confirmed dispatch gap

`Service::RecordChunkTrim` can commit a discard list on a sealed Group and enqueue one Trim ticket per replica slot. The standalone `ChunkControl::ApplyWork` returns `Unsupported` for this action before accessing RS or CS. The module fixture accepts the same action and supplies a successful receipt. This path already existed on `d00c2f9`. Blob tail and front truncation generate separate reclamation work for detached Groups. [Producer](../../src/metaserver/lifecycle.cc) · [Standalone adapter](../../src/metaserver/chunk_control.cc) · [Fixture](../../tests/ut/metaserver_fixture.cc)

To reproduce, create a sealed three-replica Group containing one complete interior page, finish its Seals and call `RecordChunkTrim` for that page. Lease the three tickets and pass each to both adapters. With the real MS service, an in-memory catalog and an unmodified standalone adapter, the fixture accepted all three and the standalone adapter returned `Unsupported` three times. After recording the failures and advancing store time past backoff, the same three task IDs were leased again at generation 3. This leaves the authoritative trim list available to repair, while physical discard remains outstanding.

Prioritize an end-to-end regression for this action before extending the dispatcher. Pass the bound UID and convert authorized interior pages to logical byte ranges using `kPayloadBytes`. With a real CS, verify retained neighboring bytes, partial completion and retry, and a drained Ready index only after success. Maintain explicit coverage of each action at the standalone adapter boundary. `ReplicaWork::Operation()` currently classifies its last alternative as Trim by default. An exhaustive mapping would make a newly introduced action visible during compilation. [Task kinds](../../include/kyte/meta/maintenance.h) · [CS trim contract](../../src/chunkserver/local_chunk.cc)

### Structural and performance priorities

An indexed queue still has a contention point after the Ready scan. A local PostgreSQL 15.19 experiment used two sealed Groups with three due tickets each, independent MS service instances and a third database session observing lock waits. With one Group held `FOR UPDATE`, the claimant locked all six Ready keys and waited on its bulk Group `FOR SHARE` read. A second claimant returned zero tickets although the other Group was available. In all three trials, both Groups reached the first claimant after releasing the lock. Each trial held the lock for at least 150 ms after observing the wait. The control claim returned six tickets in 83 ms, and the blocked claims took 236–240 ms. This demonstrates coupling within a claim page. Typical lock frequency and sustained throughput require a workload measurement. [Group prefetch](../../src/metaserver/sql/store.cc) · [Claim scan](../../src/metaserver/work_claim.cc)

| Priority | Observed behavior | Action and verification |
|---|---|---|
| Completed in this review | Disk grouping, lane admission and the catalog claim originally shared a private `Service` definition and a large maintenance translation unit. | The internal claim module owns the scan and lease transaction. Its packet choice takes explicit inputs and uses no store, clock, lock or RPC. The unified UT exercises the 32-item boundary, busy disks, same-named disks on different nodes, immediate-dispatch work and individual Seal retries. [Policy](../../src/metaserver/work_claim.h) · [Tests](../../tests/ut/metaserver_seal_worker_test.cc) |
| 1. Measure claim cost before changing batching | Claims and results share the foreground SQL pool. Only GC gets its own connection budget and checks foreground saturation. At INFO, a normally completed Seal also produces two Ready-key removal events, one on claim and one on completion. Logging runs on the caller after connection release. | Measure checkout wait, task and Group reads, lease writes, commit and post-commit log time at a fixed arrival rate. Record tickets per claim, due age and foreground Close P99. Preserve the deletion audit when testing log delivery costs. [SQL access](../../src/metaserver/sql/store.cc) · [Removal log](../../src/metaserver/metadata_audit.cc) |
| 2. Give each operation ownership of its proof | `RecordWork` handles stale claims, retries, probes, fences, verified tails, repairs, Seals and deletion. Generic claim and receipt checks live in the Seal-specific file. Both the individual and bulk Seal paths can update the same Group. | Keep the transaction envelope and current-ticket check common. Extract a decision into its existing lifecycle or repair module when it changes. Compare individual and batched outcomes for stale generations, changed UIDs, partial success and replay. Keep ordinary Seal bulk SQL. [General result](../../src/metaserver/maintenance.cc) · [Bulk result](../../src/metaserver/seal_receipts.cc) |
| 3. Exercise both worker drivers | Embedded `ProcessReplicaWork` executes tickets individually. The module chaos fixture uses this path. The standalone `PhysicalWorker` buffers a claim page and dispatches concurrent packets. Its dedicated UT covers partial replies and a late worker after takeover. | Keep the deterministic driver for decision tests. Add a mixed Seal/Delete backlog and a slow disk to the production-worker fixture before adding another bulk action. Use a running MS for scheduling and throughput measurements. [Module fixture](../../tests/ut/metaserver_fixture.cc) · [Worker tests](../../tests/ut/metaserver_seal_worker_test.cc) · [MS benchmark](../benchmarks/metaserver.md#range-worker-capacity) |
| 4. Make background budgets visible | `RunMaintenanceLoop(bool)` selects between two threads with different work. The catalog turn shares one transaction between session expiry and bounded prefix/suffix reclamation. Each reclaim path currently takes at most four Groups per turn. A large tail cut still detaches its old mappings in the publishing transaction. | Use separate named host entry points when these loops next change. Track the age of released Groups waiting for ticket creation. The current Ready gauge keeps the age from the last nonempty page sampled. Benchmark tail cuts by detached Group count before changing the transactional boundary. [Host](../../src/metaserver/metaserver.cc) · [Range reclamation](../../src/metaserver/resize.cc) |

For the next claim experiment, allow a worker to defer a contended Group and commit eligible siblings in the page. Leave the deferred tickets' Ready keys and generations intact. A skipped lock is insufficient evidence that the Group disappeared or that its decision is obsolete. Preserve the due cursor so repeated visits to the same busy Group give other Groups a turn. Verify both forward progress and the late-worker rejection with two MS instances on a shared PostgreSQL primary.

The three existing trials at `679dbc6` used one MS, PostgreSQL on tmpfs and 128 simulated disks. The medians were 21.76 s accumulated in claiming, 0.049 s in the disk adapter and 3.92 s in result recording. They reached 1,805 completed Seals/s including drain, against 8,192/s for the 256 GiB/s sizing case. The counters include application work and catalog operations. A real-device test is needed to quantify disk latency. [Workload, assumptions and raw samples](../benchmarks/metaserver.md#range-worker-capacity)

Keep three explicit boundaries when extending the worker. `ClaimReady` returns leased decisions after commit. `ExecuteWork` and `ExecuteBatch` convert those decisions to per-ticket observations and never update the catalog. `ReportResults` revalidates each observation and owns its durable outcome. Today `ExecuteBatch` infers a Seal batch from a packet containing multiple tickets. Before adding a second batchable action, identify the operation explicitly on the local packet and keep individual outcomes for every slot. The packet format can stay local to the coordinator. [Execution](../../src/metaserver/maintenance.cc) · [Result processing](../../src/metaserver/seal_receipts.cc)

## Boundaries outside the MS worker

| Existing source and principal class | Assessment |
|---|---|
| `src/sdk/blob_close.cc`, `blob_resize.cc` and `blob_connections.cc` — `BlobIo`, `BlobRuntime`, `BlobConnections` | The SDK publishes the logical change first. Both Seal and Delete hints reuse connection access and send permits. A Seal expands Group decisions by disk, while a Delete already carries the physical binding. Keep these action-specific builders small and use the existing connection owner. [Seal hints](../../src/sdk/blob_close.cc) · [Range hints](../../src/sdk/blob_resize.cc) · [Disk connections](../../src/sdk/blob_connections.cc) |
| `src/rootserver/store.cc` and `src/metaserver/control_disks.cc` — `RootStore`, `ControlDisks` | RS owns membership and routing. MS resolves disks through a bounded connection adapter. A directory failure and an observation from a bound disk have different consequences for isolation. Preserve this distinction when extracting execution code. [RS store](../../src/rootserver/store.cc) · [MS disk adapter](../../src/metaserver/control_disks.cc) |
| `src/service/maintenance_scheduler.cc` and `src/chunkserver/local_chunk.cc` — `MaintenanceScheduler`, `LocalChunkStore` | CS schedules disk-local housekeeping and checks the local UID before physical mutation. Its scheduler has a process lifetime. MS work must survive restart and transfer between instances. Keep the two scheduling mechanisms independent. [CS scheduler](../../src/service/maintenance_scheduler.cc) · [Local storage](../../src/chunkserver/local_chunk.cc) |
| `src/metastore/sql.cc` and `src/metaserver/sql/store.cc` — `SqlPool`, `SqlMetadataStore` | Generic database connections and transactions belong in metastore. MS owns which records to lock, what a claim means and when a result is valid. Place workload-specific optimizations in the MS adapter. [SQL driver interface](../../src/metastore/sql.cc) · [MS SQL adapter](../../src/metaserver/sql/store.cc) |
