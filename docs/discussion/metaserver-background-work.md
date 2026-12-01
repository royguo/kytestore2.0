# MetaServer background work ownership

This review covers the Close, Sync and range-publication changes merged at `e0e7cff` and the physical scheduler and PostgreSQL path through `711e831` on 2026-12-01. A logical Blob decision becomes visible when its catalog transaction commits. MS owns the follow-up work for physical changes. A client may disappear immediately after publication.

## Source tree and owners

```text
include/kyte/meta/
  maintenance.h           ReplicaWork, WorkTicket, WorkEvidence: durable decisions and proof types
  store.h                 Transaction, TaskRecord, GroupRecord: transactional catalog contract
  physical_work.h         PhysicalWorkQueue and PhysicalExecutor: lease, execution and receipt interfaces
  service_options.h       ServiceOptions: budgets, claim leases and retry defaults
src/metaserver/
  metaserver.cc           MetaServer: membership, catalog maintenance, physical worker and GC lifetimes
  lifecycle.cc, resize.cc Service: publish decisions, retire Groups and enqueue their physical work
  background/
    work_claim.{h,cc}     Service::ClaimReady and WorkClaimWindow: lease decisions and choose disk packets
    physical_worker.*     PhysicalWorker: schedule bounded lanes, collect completions and yield to foreground load
    physical_executor.cc  PhysicalExecutor: run authorized individual or batch calls outside the transaction
    work_driver.cc        Embedded worker entry point, outcome logging and physical metrics
  chunk_control.cc        ChunkControl: resolve the bound disk, issue RPCs and return observations
  maintenance.cc          Service: validate current authority, complete or retry tickets and run catalog maintenance
  seal_receipts.cc        Service::ReportResults: commit healthy proofs in bulk and reconcile exceptional tickets
  lease_closer.cc         Service: writer takeover, frozen extent decisions and validation of writer proofs
  frozen_quorum.cc        FrozenQuorum: evaluate frozen evidence against layout and acknowledgement rules
  placement.cc            PlacementPolicy: choose eligible disks from a supplied topology
  replica_health.cc       ReplicaHealthPolicy: evaluate readable and replaceable slot sets
  replica_isolation.cc    Service: inspection, quarantine and spare selection
  replicas.cc             Service: report, authorize and adopt a repaired replica
  metadata_gc.cc          MetadataGc: collect eligible catalog records with its own budget
  sql/store.cc            SqlMetadataStore: pool selection, transaction isolation and row locks
```

The standalone host starts separate membership, catalog maintenance, physical work and GC threads. Catalog maintenance expires sessions and expands released mappings into work. The physical coordinator leases work and collects results. The Photon host defaults to 128 in-flight physical packets per MS, with at most two per disk per coordinator, 32 ordinary Seals per same-disk packet and 256 tickets per claim page. GC removes eligible catalog records after their dependencies clear. These jobs have different progress conditions. Placement, replica-health and quorum calculations already take explicit inputs and can run without the scheduler or a database. [Host loops](../../src/metaserver/metaserver.cc) · [Service options](../../include/kyte/meta/service_options.h) · [Disk batch limit](../../include/kytestore/protocol/disk_seal.h) · [GC](../../src/metaserver/metadata_gc.cc)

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

The claim takes exclusive task locks and shared Group locks after scanning the due index with `SKIP LOCKED`. Disk I/O starts after commit. Each claim generation fences late results. A packet exists only in one coordinator's memory. Each slot keeps its own durable ticket, including when several share one RPC or transaction. A missing Seal bitmap bit goes through individual execution on a later claim. [Claim transaction](../../src/metaserver/background/work_claim.cc) · [Worker](../../src/metaserver/background/physical_worker.cc) · [Receipt validation](../../src/metaserver/seal_receipts.cc)

## Replica Trim execution

At `56289ef`, the standalone disk adapter returned `Unsupported` for each replica Trim that the catalog scheduled. It retried the same decision indefinitely. The current adapter binds the Trim to the local UID, converts each authorized interior page range to logical bytes with `kPayloadBytes`, and returns one proof after every range succeeds. A partially executed decision can be replayed on the same UID. The real-process test verifies both discarded ranges and their neighbors on each replica. EC projections remain a separate decision. [Physical adapter](../../src/metaserver/chunk_control.cc) · [Real-process test](../../tests/ut/blob_cluster_test.cc)

## Claim and result transactions

The worker samples an upper due time, walks the ordered Ready keys and wraps once it reaches that bound. A locked Work or Group is deferred without renewing its lease. A separate, nonlocking lookup distinguishes a contended row from a missing dependency. The SQL regression holds the Group or Work lock until the other eligible tickets have been claimed and checks the original generation after release. [Claim policy](../../src/metaserver/background/work_claim.cc) · [PostgreSQL regression](../../tests/ut/postgres_metastore_test.cc)

The foreground, physical work and catalog housekeeping have separate connection budgets. Catalog housekeeping shares its one connection with GC and yields on conflicting row locks. The physical coordinator can complete outstanding calls under pressure. When the foreground pool is saturated, the coordinator remembers that pressure for 250 ms. It admits at most one wave per interval, capped at 32 tickets and two tickets per free lane. A brief connection return between requests cannot reopen a full claim page. The catalog clock determines durable lease expiry and the local monotonic clock controls admission. [SQL adapter](../../src/metaserver/sql/store.cc) · [Worker](../../src/metaserver/background/physical_worker.cc)

A normal claim uses one transaction for the selected tickets. The result transaction removes the leased Ready keys and publishes the affected Groups and completed tickets together. Exceptional proofs go to their domain handler. Any ambiguous commit retains the generation and UID checks on replay. Per-Group retirements reserve a contiguous span for known Delete tickets through the existing allocator. [Seal receipts](../../src/metaserver/seal_receipts.cc) · [Retirement](../../src/metaserver/lifecycle.cc)

### PostgreSQL commands for an ordinary Seal

At `711e831` the SDK Close decision publishes the new EOF and the physical work in the same transaction. Each affected slot gets a Work body, a time-ordered Ready key and a GC ownership key. These are key families in `ms_records`. Completion removes Ready and marks Work complete. GC later follows the ownership edge. A cached numeric ID range usually supplies the task IDs. [Seal publication](../../src/metaserver/lifecycle.cc) · [Ticket keys](../../src/metaserver/maintenance.cc)

We captured commands from the physical coordinator's PostgreSQL backend in a private 24-Blob run. The 3,072 healthy slot confirmations used 12 nonempty claims and 12 healthy receipt transactions. Two empty claims were also observed. The numbers below count SQL commands executed by PostgreSQL, including connection return after COMMIT. libpq currently waits for each command's result before sending the next one. Per-disk RPC packets and database batches can have different boundaries. [Counts from the PostgreSQL command log](../benchmarks/samples/metaserver/711e831-physical-round-trips.csv)

| Order | Transaction A, claim a due page | Transaction B, record healthy receipts |
|---:|---|---|
| 1 | `BEGIN READ COMMITTED` | `BEGIN READ COMMITTED` |
| 2 | Verify durable writable primary, pin schema version `FOR SHARE`, obtain database time and set the ordered-scan preference for this transaction | Same entry guard |
| 3 | Scan Ready from cursor to the sampled due time, ordered and bounded, `FOR UPDATE SKIP LOCKED` | Lock Work for all returned task IDs, ordered, `FOR UPDATE` |
| 4 | Read and lock Work for the due IDs, ordered, `FOR UPDATE SKIP LOCKED` | Lock deduplicated Groups, ordered, `FOR UPDATE` |
| 5 | Read and lock deduplicated Groups, ordered, `FOR SHARE SKIP LOCKED`. Validate current decision and target in memory | Delete the exact leased Ready keys in one statement and verify affected count |
| 6 | Delete the old Ready keys in one statement and verify affected count | One bulk UPSERT of completed Work records and each changed Group's merged durable-slot bits |
| 7 | One bulk UPSERT of Work with incremented claim generation and new Ready keys at lease expiry | Recheck primary durability and schema after possible waits or writes |
| 8 | Recheck primary durability and schema | `COMMIT`, then publish completion metrics |
| 9 | `COMMIT`, then release tickets to the executor | Return session to pool with `DISCARD ALL` |
| 10 | Return session to pool with `DISCARD ALL` | |

A nonempty claim cost ten commands and a healthy receipt batch cost nine. The six commands on an empty claim were begin, entry guard, Ready range, final guard, commit and reset. Both physical transactions use a full rollback on error and omit savepoints. When `SKIP LOCKED` omits dependencies, up to two additional nonlocking existence probes distinguish contention from a corrupt dangling reference. These details are specific to the PostgreSQL adapter. [SQL operations](../../src/metaserver/sql/store.cc) · [Claim](../../src/metaserver/background/work_claim.cc) · [Receipt](../../src/metaserver/seal_receipts.cc)

After A commits, Photon lanes issue CS calls without a SQL lease. First-attempt, ordinary Seals for one disk can share a packet. A warm connection serves that disk directly. A cold connection resolves the node/disk through RS. The MS records a successful bit against that slot's bound UID, revision and expected physical end. Unconfirmed bits take individual reconciliation and a later attempt. An unsupported batch RPC falls back to individual calls. The coordinator flushes collected results when the wave completes, the page fills or 10 ms elapse with work to flush. [Packet selection](../../src/metaserver/background/work_claim.cc) · [Disk execution](../../src/metaserver/background/physical_executor.cc) · [Connection ownership](../../src/metaserver/control_disks.cc)

The receipt transaction rechecks generation, Group decision, target, durable evidence and physical EOF under fresh locks. Another MS can replace an expired claim while a disk call is outstanding. A late owner cannot publish proof for the newer claim. A lost claim acknowledgement leaves the slot recoverable at lease expiry. A lost receipt acknowledgement leaves either a completed Group and task or a claim that can expire and be replayed. The healthy batch can retry Busy up to three times within its deadline. Individual failures, Fence, Check, Repair and Install use `RecordWork` and their own evidence checks. Failed current work is rescheduled with backoff as appropriate. [Claim and generation checks](../../src/metaserver/seal_receipts.cc) · [Domain-specific reconciliation](../../src/metaserver/maintenance.cc)

The two Group reads protect different decisions. The claim checks that MS may still send the physical operation to that bound unit. The receipt rechecks the Group after the RPC and merges proofs against the latest committed sibling bits. A stale in-memory Group can contain both an obsolete binding and an incomplete set of sibling confirmations. Merging statements must preserve these two checks on either side of CS execution.

### Which maintenance work goes through this queue

| Owning loop or action | Source of work and completion |
|---|---|
| `MetaServer::RunCatalogLoop` | Calls `Service::Maintain` to expire sessions and turn released prefixes or detached Groups into bounded physical work. The physical coordinator can also receive tasks directly from the transaction publishing a Blob decision. |
| Seal | An ordinary first attempt can use a same-disk packet. A healthy finalization merges slot confirmations by Group. Binding admission and writer recovery use an individual decision and its proof. |
| Fence and VerifyTail | The closer records operation- and writer-specific evidence. Its domain handler decides whether the frozen evidence and tail are sufficient to publish the previous writer's extent. |
| CheckChunk, Install, Repair and Cleanup | A check examines the specified physical binding. Isolation and spare selection use direct evidence and elapsed grace. Installation and verified repair can update the Group binding. Cleanup acts on the authorized old or staged unit. A failure to resolve RS is recorded separately from a directly observed disk failure. |
| Trim, Delete and InspectCreation | The task carries the authorized range or the identity of the unit to remove. Its individual result advances the current decision or schedules a retry. |
| `MetaServer::RunGcLoop` | An independent catalog-GC loop reclaims eligible metadata under its own budget. Completed physical Work can remain in the catalog after its Ready entry is gone. |

Only the ordinary healthy Seal path has the measured nine-command result transaction. A single-item physical RPC can still contribute its proof to that batch. Individual reconciliation can also read the Blob, update incidents, schedule successor work or finish a pending writer transition in the same transaction. [Host loops](../../src/metaserver/metaserver.cc) · [Action definitions](../../include/kyte/meta/maintenance.h) · [Individual results](../../src/metaserver/maintenance.cc)

### Opportunities for review

| Candidate | Expected change on a healthy page | Invariant and acceptance check |
|---|---|---|
| Combine Ready deletion and catalog UPSERT in a data-modifying CTE | One fewer SQL command and one fewer network exchange in each nonempty transaction. Claim 10 → 9, receipt 9 → 8 with the current reset. | Inputs must touch disjoint keys in this command. New Ready expiry is strictly later than the deleted due key. Return and check the count of deleted rows. Roll back the whole page on mismatch. Test stale generation, a missing Ready key and ambiguous commit. [PostgreSQL data-modifying CTEs](https://www.postgresql.org/docs/15/queries-with.html#QUERIES-WITH-MODIFYING) |
| Pipeline the receipt's two known lock reads on the same connection | Two commands, one network wait. Both key lists are available from the returned tickets before the Work query completes. | Preserve Work-before-Group locking and drain both protocol results. Validate every real row and binding after both reads. Claim discovers Group IDs by decoding Work, so it has an additional dependency. [libpq pipeline ordering](https://www.postgresql.org/docs/15/libpq-pipeline-mode.html) |
| Fast empty check on the idle path | A single, guarded, indexed due-key probe can avoid the six-command empty transaction. A hit enters the existing claim transaction. | Use database time and a bounded next poll. A newly committed or newly unlocked ticket must become eligible on the next sweep. Measure idle query rate and wake latency independently of burst throughput. |
| Narrow session reset to closed catalog transactions | Up to one fewer exchange for each successful eligible transaction. | Explicitly restrict eligible SQL, preserve reset for generic leases, and retire connections after an inconclusive exchange. A generic lease can hold advisory locks, settings and temporary objects. |
| Revisit the final guard | The initial shared schema lock is held until commit. Bundling the final durability check with the final write is possible if failure aborts the transaction. | An actual PostgreSQL regression weakens synchronous commit during a write. A final check must still precede a confirmed commit. Client pipelining of a scalar check and unconditional COMMIT cannot enforce this rule. |

A separate concurrency experiment can overlap one receipt transaction with the next independent claim on one MS. This would increase database concurrency even if the command count stays fixed. Compare marginal throughput, oldest due ticket and Close p99 on the same primary, under steady arrivals and conflicting Groups. The actual CS call stays between committed claim and receipt. [PostgreSQL guard and contention tests](../../tests/ut/postgres_metastore_test.cc) · [Single-MS measurements](../benchmarks/metaserver.md#postgres-prepared-physical)

### Baseline review at `56289ef`

At this revision, the claim path had a contention point after the Ready scan. A local PostgreSQL 15.19 experiment used two sealed Groups with three due tickets each, independent MS service instances and a third database session observing lock waits. With one Group held `FOR UPDATE`, the claimant locked all six Ready keys and waited on its bulk Group `FOR SHARE` read. A second claimant returned zero tickets although the other Group was available. In all three trials, both Groups reached the first claimant after releasing the lock. Each trial held the lock for at least 150 ms after observing the wait. The control claim returned six tickets in 83 ms, and the blocked claims took 236–240 ms. This demonstrates coupling within a claim page. Typical lock frequency and sustained throughput require a workload measurement. [Group prefetch](../../src/metaserver/sql/store.cc) · [Claim scan](../../src/metaserver/background/work_claim.cc)

| Baseline question | Status on the optimization branch | Remaining measurement |
|---|---|---|
| Can one hot task block its neighbors? | Concurrent PostgreSQL tests hold one Group or work ticket through a second claim. Three of six tickets proceed with the Group locked and five with one ticket locked. The deferred generation stays intact. | Test several MS processes against a continuously replenished queue with slow disks. [PostgreSQL regression](../../tests/ut/postgres_metastore_test.cc) |
| Can healthy and exceptional proofs share a batch? | Healthy slots advance in one transaction. An invalid proof takes only its own reconciliation path. The domain checks still validate the generation, UID and revision. | Compare hot and independent Groups during receipt publication. [Receipt validation](../../src/metaserver/seal_receipts.cc) · [Proof regression](../../tests/ut/metaserver_seal_worker_test.cc) |
| Do the two worker drivers agree? | The deterministic embedded driver and standalone scheduler share the physical executor. The standalone tests cover a slow disk, a partial reply, worker takeover and conflicting proofs. | Exercise a sustained mixed Seal/Delete backlog before adding another bulk action. [Worker tests](../../tests/ut/metaserver_seal_worker_test.cc) |
| Which operations still share budgets? | The host has independent catalog, physical and GC entry points. Catalog expiry and bounded prefix/suffix reclamation use the maintenance connection shared with GC. | Measure large tail cuts by detached Group count and time from release to ticket creation. [Host](../../src/metaserver/metaserver.cc) · [Range reclamation](../../src/metaserver/resize.cc) |

The three existing trials at `679dbc6` used one MS, PostgreSQL on tmpfs and 128 simulated disks. The medians were 21.76 s accumulated in claiming, 0.049 s in the disk adapter and 3.92 s in result recording. They reached 1,805 completed Seals/s including drain, against 8,192/s for the 256 GiB/s sizing case. The counters include application work and catalog operations. A real-device test is needed to quantify disk latency. [Workload, assumptions and raw samples](../benchmarks/metaserver.md#range-worker-capacity)

Keep three explicit boundaries when extending the worker. `ClaimReady` returns leased decisions after commit. `ExecuteWork` and `ExecuteBatch` convert those decisions to per-ticket observations and never update the catalog. `ReportResults` revalidates each observation and owns its durable outcome. Today `ExecuteBatch` infers a Seal batch from a packet containing multiple tickets. Before adding a second batchable action, identify the operation explicitly on the local packet and keep individual outcomes for every slot. The packet format can stay local to the coordinator. [Execution](../../src/metaserver/background/physical_executor.cc) · [Result processing](../../src/metaserver/seal_receipts.cc)

## Verification

The local Clang/libc++ CI workflow at service revision `77f9687` passed all 72 unified cases, the SDK, MS, RS, CS and cluster chaos targets, and the installed C and C++ examples. The MS chaos suite exercised 90 seeded trials. The cluster gate ran 19 real-process scenarios, including disk outage and return, slow range work and writer loss after Close. The PostgreSQL contention cases and the two-disk replica Trim regression use production adapters. Capacity numbers use a separate, immediately responding disk fixture. [Service tests](../../tests/ut/metaserver_seal_worker_test.cc) · [PostgreSQL regressions](../../tests/ut/postgres_metastore_test.cc) · [Physical Trim regression](../../tests/ut/blob_cluster_test.cc) · [Benchmarks](../benchmarks/metaserver.md#background-claim-capacity)

## Boundaries outside the MS worker

| Existing source and principal class | Assessment |
|---|---|
| `src/sdk/blob_close.cc`, `blob_resize.cc` and `blob_connections.cc` — `BlobIo`, `BlobRuntime`, `BlobConnections` | The SDK publishes the logical change first. Both Seal and Delete hints reuse connection access and send permits. A Seal expands Group decisions by disk, while a Delete already carries the physical binding. Keep these action-specific builders small and use the existing connection owner. [Seal hints](../../src/sdk/blob_close.cc) · [Range hints](../../src/sdk/blob_resize.cc) · [Disk connections](../../src/sdk/blob_connections.cc) |
| `src/rootserver/store.cc` and `src/metaserver/control_disks.cc` — `RootStore`, `ControlDisks` | RS owns membership and routing. MS resolves disks through a bounded connection adapter. A directory failure and an observation from a bound disk have different consequences for isolation. Preserve this distinction when extracting execution code. [RS store](../../src/rootserver/store.cc) · [MS disk adapter](../../src/metaserver/control_disks.cc) |
| `src/service/maintenance_scheduler.cc` and `src/chunkserver/local_chunk.cc` — `MaintenanceScheduler`, `LocalChunkStore` | CS schedules disk-local housekeeping and checks the local UID before physical mutation. Its scheduler has a process lifetime. MS work must survive restart and transfer between instances. Keep the two scheduling mechanisms independent. [CS scheduler](../../src/service/maintenance_scheduler.cc) · [Local storage](../../src/chunkserver/local_chunk.cc) |
| `src/metastore/sql.cc` and `src/metaserver/sql/store.cc` — `SqlPool`, `SqlMetadataStore` | Generic database connections and transactions belong in metastore. MS owns which records to lock, what a claim means and when a result is valid. Place workload-specific optimizations in the MS adapter. [SQL driver interface](../../src/metastore/sql.cc) · [MS SQL adapter](../../src/metaserver/sql/store.cc) |
