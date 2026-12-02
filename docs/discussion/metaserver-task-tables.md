# MetaServer task tables by responsibility

**Merged into main on 2026-12-01 at `4f81508`.** Three PostgreSQL tables cover the 16 durable actions in the
MetaServer. Each table follows the acknowledgement and scheduling rules of its owning worker. A stable
subtype identifies the action inside the table. Add a table when a new family needs its own work unit,
scheduling budget and completion rule. Add a subtype when an existing family already provides all three.

## Families and owners

| Table | Durable subtypes | Unit of work and owner |
|---|---|---|
| `ms_task_chunk_lifecycle` | `Seal`, `Trim`, `Delete`, `InspectCreation`, `Fence`, `VerifyTail`, `CheckChunk`, `Install`, `Repair`, `Cleanup` | One physical ticket. The physical worker claims it, performs I/O outside the transaction and submits evidence. Most tickets address a slot. A VerifyTail ticket addresses a frozen Group and can read several slots. |
| `ms_task_catalog_maintenance` | `ExpireSession`, `ReclaimPrefix`, `ReclaimDetached` | One resumable catalog operation. The catalog worker advances a bounded page and commits its cursor and any resulting physical tickets together. Session expiry can span many owned Blobs. |
| `ms_task_gc` | `Session`, `Group`, `Blob` | One candidate for metadata collection, identified by object type and ID. The GC worker checks current references, then collects, advances its cursor or schedules another check. |
| `ms_task_blob_inspection` (future) | A scheduled sweep of Blob metadata when implemented | Reserve the name. A sweep would use a bounded namespace range, a Blob ID cursor and its own rate budget. Introduce its table with its first producer and consumer. |

A tail truncation illustrates the boundary. It may detach an old Group while its Blob offsets are already
available for reuse. Catalog maintenance retires that specific Group and creates conditional deletion tickets.
The physical worker then asks each CS to delete its bound Chunk. GC can eventually remove the retired Group
and reverse mappings after confirming that references and physical obligations have cleared.

`CheckChunk` handles a reported problem on one physical binding. `VerifyTail` collects evidence for writer
takeover. A periodic Blob inspection would select Blobs even in the absence of either event. For a future
sweep, persist one cursor per bounded scan range. If a page reveals a suspect binding, commit its deduplicated
CheckChunk ticket with that page's cursor. This bounds scheduling rows by scan ranges and outstanding findings.

### Current source ownership

```text
include/kyte/meta/
  maintenance.h              ReplicaWork, WorkTicket and evidence for physical operations
  store.h                    GroupRecord, TaskRecord and the catalog Transaction interface
src/metaserver/
  background/work_claim.cc   Service::ClaimReady and WorkClaimWindow for admission and leases
  background/physical_worker.cc  PhysicalWorker for bounded dispatch and collection
  unit_receipts.cc           Service::ReportResults for ordinary Seal and UID-bound Delete proofs
  maintenance.cc             Service::RecordWork and Service::Maintain
  lease_closer.cc, resize.cc Session expiry, prefix reclamation and detached Group retirement
  metadata_gc.cc             MetadataGc for reference checks and bounded collection
  sql/physical_tasks.cc      PhysicalTasks for ticket storage, due scans, batches and owner lookups
  sql/catalog_tasks.cc       CatalogTasks for catalog maintenance and GC natural keys and continuations
```

Keep the existing worker entry points and the action-specific decisions in their owning modules. The MS store
owns table access in the caller's transaction. RS heartbeats and in-process timers retain their present
lifetimes. The Group membership anchor, writer barriers and GC coordinator lease remain catalog facts.
[Physical work contract](../../include/kyte/meta/maintenance.h) · [Catalog worker](../../src/metaserver/maintenance.cc) ·
[GC](../../src/metaserver/metadata_gc.cc)

## Keys, payloads and indexes

| Table | Primary key | Other indexes and payload |
|---|---|---|
| `ms_task_chunk_lifecycle` | `(namespace_id, task_id)` | Due index on `(namespace_id, available_at_us, task_id)` for nonterminal tickets. Ownership index on `(namespace_id, blob_id, group_id, task_id)` across all states. |
| `ms_task_catalog_maintenance` | `(namespace_id, action, owner_id, subject_id)` | Due index on `(namespace_id, action, available_at_us, owner_id, subject_id)`. ExpireSession uses the session as owner, ReclaimPrefix uses the Blob, and ReclaimDetached uses the Blob plus its original Group as subject. Use zero for an absent subject. |
| `ms_task_gc` | `(namespace_id, object_kind, object_id)` | Due index on `(namespace_id, available_at_us, object_id, object_kind)`. Store the continuation and the owner identity needed for collection. Different object kinds can use the same numeric ID. |

**Physical ticket.** Store the action, Blob and Group IDs, applicable slot and unit binding, decision revision,
state, next eligible time, claim owner and generation, last error and retry count in typed columns. Retain the
namespace Task allocator and contiguous Seal ticket ranges. Use a bounded, versioned payload selected by the
action for inputs known at creation. A Seal carries its decided EOF, time and optional proof. A Trim carries
page ranges. A Cleanup carries the old binding and any required final Seal. Encode each fact once, and reject
a payload that disagrees with its action. Resolve endpoints at execution and revalidate mutable Group authority
where required. After cutover every physical receipt, including one with empty failure evidence, locates its
ticket directly by primary key. Its stored action selects the evidence validator.

**Catalog work.** Store the expected expiry and owner cursor for ExpireSession. Coalesce the exclusive end for
ReclaimPrefix by maximum. Scope ReclaimDetached to the original Group ID because logical offsets can be reused.
A session renewal and its due-time change share a transaction. GC uses one natural key per object and bounds its
Group task scan by the last visited task ID. A scheduling replay must preserve any progress that remains valid.

The physical due index covers retries and expired leases. Pending and leased rows have a non-null
`available_at_us`; terminal rows have a null value and retain their ownership index entry until collection.
MS uses database time. The PostgreSQL schema verifier checks the partial-index predicate.
The catalog worker discovers one action at a time, so its due index leads with the action. GC scans all
object kinds in deadline order and breaks ties by object ID, then kind. [PG schema verifier](../../src/metastore/postgres/schema.cc) ·
[PostgreSQL partial indexes](https://www.postgresql.org/docs/15/indexes-partial.html)

## Claim and completion

```mermaid
sequenceDiagram
    participant M as Foreground MS
    participant P as PostgreSQL
    participant W as Physical worker
    participant C as ChunkServer
    M->>P: Commit Group decision and its physical tickets together
    W->>P: Claim an admitted batch from the physical due index
    P-->>W: Confirm the lease generations and return execution inputs
    W->>C: Run the bound operations
    C-->>W: Return evidence for responding slots
    W->>P: Commit the proven subset and its Group effects
    opt Missing response or lost worker
        W->>P: Reclaim eligible unfinished tickets on expiry
    end
```

- Physical work uses one due scan across actions and keeps the shared per-process and per-disk budgets.
  Page through a finite due range, skip busy disks and revisit skipped jobs. Lock eligible tickets with
  `FOR UPDATE SKIP LOCKED`, revalidate any required Group authority and grant the admitted batch in a short
  transaction. Dispatch after confirmed commit. A lost commit reply leaves the grant recoverable by expiry.
  Lease time uses the new generation times the configured base, initially 30 seconds. Log reclaims after commit.
  [Claim policy](../../src/metaserver/background/work_claim.cc) · [PostgreSQL locking clauses](https://www.postgresql.org/docs/15/sql-select.html)
- On a physical receipt check the grant generation, decision, binding and evidence. A repeated confirmed proof
  is idempotent. If 29 of 32 Seals have valid proofs, commit those 29 and merge their donor changes once per
  affected Group in the same transaction. Retry explicit failures with backoff and let unanswered leases expire.
  A late worker cannot overwrite a newer grant. Reopening a Fence or Cleanup invalidates the old claim and
  preserves its generation counter. [Receipt handling](../../src/metaserver/unit_receipts.cc)
- Catalog and GC work can lock a due job, recheck the object, apply one page and advance or delete the job in a
  single short transaction. Keep their separate budgets. Before removing a Group, check its membership anchor,
  current bindings and owned tickets, including Cleanup that may reopen after retirement. Serialize the final
  dependency check with new tickets or reopens for that Group. Record confirmed removals in the MS log.

## Review and acceptance

The candidate switches all three families together for a fresh PostgreSQL schema (version 28). Existing
workers and the in-memory transaction contract can exercise each subtype independently. The following
review order identifies the behavior to verify at each boundary. [Measurements](../benchmarks/metaserver.md#task-family-catalog)

| Step | Scope | Gate |
|---:|---|---|
| 1 | Introduce `ms_task_chunk_lifecycle` and switch Seal end to end, including proof-carrying Seals. | The Close decision and enqueues commit atomically. Exercise partial batches, stale generations, worker loss and authority changes. Compare mixed-load Seal drain rate, oldest due age and foreground Close p99 against main. |
| 2 | Move the other nine physical actions into the same table, one reviewed action at a time. | For each action switch producer, claim, receipt and GC ownership together. Cover InspectCreation producing Delete, Fence reopening, Group-wide VerifyTail, replacement and conditional Cleanup. |
| 3 | Move session expiry and the two range-reclamation actions to `ms_task_catalog_maintenance`. | Renew a session during expiry, coalesce repeated front truncations, restart mid-page and reuse a detached Group's old offset. Confirm the successor physical work survives each transition. |
| 4 | Move the Session, Group and Blob candidates to `ms_task_gc`. | Verify collection ordering, continuation, deferred references and a completed Cleanup that becomes eligible again. Keep the Group anchor until the final dependency check. |

A physical ticket has one authoritative row throughout its life. The reachability index covers completed
tickets until collection. An ordinary Seal can acknowledge a compact range of tickets. A proof with
additional Group effects takes the existing validated transition path, in the same transaction as its receipt.
The Group membership anchor remains part of the generic catalog until physical and logical references clear.

The benchmark includes foreground Close while workers drain, then a separate Truncate-to-GC workload.
These exercise different bottlenecks. The MS benchmark uses a local PostgreSQL primary and simulated CS
responses. The cluster chaos suite exercises the actual RPC and disk path.
