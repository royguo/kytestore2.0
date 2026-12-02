# MS metadata garbage collection

**Status** Updated 2026-12-03. Confirmed removals use the ordinary MS process log. The original schema-10 churn fixture retained 2,176 historical rows after physical work drained. The collector releases tombstones, retired groups, physical lookup rows, completed tickets and expired sessions. Mutation decisions continue to support indefinite replay. The latest cluster campaign also measured outstanding private Create probes after disk reclamation. [Original inventory](../benchmarks/metaserver.md#metaserver-history-growth) · [Implementation and operating contract](../publish/metaserver.md#metadata-garbage-collection-and-deletion-audit)

| Record family | Ownership and collection |
|---|---|
| Name, Alias | Namespace transactions release bindings and log the old ID after commit. A concurrent new binding owns its own name. GC checks the old Blob's alias prefix. |
| OwnerBlob, RemovalLease | Existing writer release and final removal clear these. Session and Blob GC honor remaining dependencies. |
| Mapping, Reclaim | Prefix or extent maintenance detaches mappings and retires groups. GC waits for the reclaim marker and mapping prefix to drain. |
| Group, Physical | Group collection validates retirement, the owner Blob, its exact mapping, remaining work, UID-specific deletion revisions and the last frozen placement hint. Conditional reverse lookup removal preserves a newer binding. |
| Work, Ready | A member index covers current, detached and staged targets. Only terminal work on a retired group can be swept. Missing staged units retain a creation-tag ticket. A previously completed sealed cleanup with an outstanding retirement revision is rechecked through the physical worker. |
| Blob | Collect after the final unlink, with zero links, no writer, pending operation, candidate, reclaim job, mapping, hint or indexed children. |
| Session, SessionExpiry | Closure, the last grant's expiry and an empty owner prefix are required. Upgrading an old closed session replays the bounded owner walk. |
| Operation, Sequence, Disk | Preserve decisions, monotonic IDs and inventory reporting authority. |
| GcDue, GcMember, GcState | Sparse ordered due keys, Blob/group/task ownership and the fenced collector lease. |

The schema-11 test campaign covered a backfill under continuous creation, upgrade restart and lease takeover, a blocked first ticket on a paged group, a sealed cleanup requiring a second receipt, name reuse and operation replay, missing rows, savepoint rollback, audit failure, duplicate delivery and a partial audit-file tail. Those MySQL runs exercised the service contract, primary-key access plans and front-end interference. A schema-10 catalog also survived a mysqld crash during schema-11 backfill. Its 901 long-lived business records remained byte-identical after a new collector drained the historical workload. The Clang/libc++ suite passed all 72 cases. The MS chaos campaign injected 1,762 audit-sink failures over 90 trials, and the process-level cluster campaign passed 14 failure scenarios with two MS instances, external MySQL and seven SPDK AIO disks. [Regression cases](../../tests/ut/metadata_gc_test.cc) · [MySQL tests](../../tests/ut/mysql_ms_test.cc) · [Benchmark results](../benchmarks/metaserver.md#schema11-gc)

Reopen when production deletion rates outrun the collector, SQL vacuum or purge lags, a saturated process log sink delays responses, or route discovery misses its SLO. Measure batch size, pacing and log throughput together. Changing the retention of operation decisions requires a replay cutoff enforced after failover. [Schema and growth review](../discussion/metaserver-mysql-scale-review.md)

## Unbound private Create probes

The December 2 real-process campaign observed `InspectCreation` tickets surviving the deletion of
their Blob. A successful private Create can lose its UID reply. A later lookup can also reach CS
before that Create, so an absent result alone cannot prove that the original command will never
create a Chunk. MS retains the creation tag. The ordinary worker backs off and hands the ticket to
reconciliation after ten failed claims by default. These probes can retain Group and Blob GC dependencies after disk usage returns to zero.
The December 2 timed campaign counted them separately and required every other physical task to drain.
[Campaign results](../discussion/cluster-chaos-soak.md) · [Retry policy](../../src/metaserver/maintenance.cc)

At the end of three independent one-hour runs, the MS had 347, 345 and 336 pending unbound
probes, respectively. All three had zero logical and physical data bytes in use. Rechecking CS
inventories still found one or two empty physical locators in each run. Those physical objects
have a separate CS cleanup path and should be measured independently of the MS probe backlog.
After the CS fix at `ba7eaf4`, the one-hour Release run retained 317 probes and the 20-minute
overlapping-fault run retained 195. All nine disks in each run had zero native locators and had
returned to their initial free capacity. Estimating the probe backlog's steady-state size or growth
rate requires a longer retention measurement.

On December 3, the ordinary worker gained a configurable retry ceiling and a durable handoff.
A separate MS worker now reads each registered disk's directory, verifies catalog ownership in batches
and rechecks the exact local incarnation before deletion. GC can release a parked task after a full
walk started after its handoff. Late private Creates remain recognizable by a namespace-derived tag
after Group GC. The real-process regression checks an unpublished grant, delayed Create and foreign UID
across Replica, EC_AW and EC_UAW. A separate SPDK process regression checks that a restart preserves
the layout and shard ordinal required to recognize an EC orphan. The soak reclamation gate requires zero
parked and runnable physical tasks after all disks return.
[Implementation and operating contract](../publish/metaserver.md#interrupted-physical-creation) · [Real-process regression](../../tests/ut/blob_cluster_test.cc)

**Open** Measure the full walk interval at production disk density and under sustained SQL pressure.
For example, 131,072 directory slots (8 TiB in 64 MiB units) need 1,024 pages. At 50 ms between
pages, pacing alone takes about 51 seconds per disk. For one MS walking 1,600 such disks sequentially,
that is about 23 hours before RPC, SQL and foreground yields. Use observed directory slot counts,
including free slots below the high-water mark, when sizing a deployment. The configured interval
is a scheduling target. An indefinitely absent disk retains its parked tasks until a separate disk
decommissioning decision.
