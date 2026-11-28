# MS metadata garbage collection

**Status** Verified for schema 11 on the `130b876` working tree, 2026-11-28. The original schema-10 churn fixture retained 2,176 historical rows after physical work drained. The schema-11 collector now releases tombstones, retired groups, physical lookup rows, completed tickets and expired sessions. Mutation decisions continue to support indefinite replay. [Original inventory](../benchmarks/metaserver.md#metaserver-history-growth) · [Implementation and operating contract](../publish/metaserver.md#metadata-garbage-collection-and-deletion-audit)

| Record family | Ownership and collection |
|---|---|
| Name, Alias | Namespace transactions release bindings and audit the old ID. A concurrent new binding owns its own name. GC checks the old Blob's alias prefix. |
| OwnerBlob, RemovalLease | Existing writer release and final removal clear these. Session and Blob GC honor remaining dependencies. |
| Mapping, Reclaim | Prefix or extent maintenance detaches mappings and retires groups. GC waits for the reclaim marker and mapping prefix to drain. |
| Group, Physical | Group collection validates retirement, the owner Blob, its exact mapping, remaining work, UID-specific deletion revisions and the last frozen placement hint. Conditional reverse lookup removal preserves a newer binding. |
| Work, Ready | A member index covers current, detached and staged targets. Only terminal work on a retired group can be swept. Missing staged units retain a creation-tag ticket. A previously completed sealed cleanup with an outstanding retirement revision is rechecked through the physical worker. |
| Blob | Collect after the final unlink, with zero links, no writer, pending operation, candidate, reclaim job, mapping, hint or indexed children. |
| Session, SessionExpiry | Closure, the last grant's expiry and an empty owner prefix are required. Upgrading an old closed session replays the bounded owner walk. |
| Operation, Sequence, Disk | Preserve decisions, monotonic IDs and inventory reporting authority. |
| GcDue, GcMember, GcState, GcAuditBatch | Sparse ordered due keys, Blob/group/task ownership, a fenced collector with its upgrade cursor, and immutable audit manifests acknowledged after durable delivery. |

The schema-11 test campaign covered a backfill under continuous creation, upgrade restart and lease takeover, a blocked first ticket on a paged group, a sealed cleanup requiring a second receipt, name reuse and operation replay, missing rows, savepoint rollback, audit failure, duplicate delivery and a partial audit-file tail. Real MySQL runs exercise the service contract, primary-key access plans and front-end interference. A schema-10 catalog also survived a mysqld crash during schema-11 backfill. Its 901 long-lived business records remained byte-identical after a new collector drained the historical workload. The Clang/libc++ suite passed all 72 cases. The MS chaos campaign injected 1,762 audit-sink failures over 90 trials, and the process-level cluster campaign passed 14 failure scenarios with two MS instances, external MySQL and seven SPDK AIO disks. [Regression cases](../../tests/ut/metadata_gc_test.cc) · [MySQL tests](../../tests/ut/mysql_ms_test.cc) · [Benchmark results](../benchmarks/metaserver.md#schema11-gc)

Reopen when production creation/deletion rates outrun the collector, the audit backlog stays full, primary purge lag rises, or route discovery latency misses its SLO. Batch size, pacing and audit delivery throughput should be evaluated together. Changing the retention of operation decisions requires a replay cutoff enforced after failover. [Schema and growth review](../discussion/metaserver-mysql-scale-review.md)
