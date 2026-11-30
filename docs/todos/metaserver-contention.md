# MS catalog contention

On 2026-11-28, schema 11 based on `130b8763cbc2` changed CreateBlob lock ordering, work claiming and route snapshot isolation. Schema 11 held the namespace counter through each durable Create commit. Schema 12 moves the counter to a demand-driven range reservation. The queue and route readers now progress during unrelated catalog writes. [Measured workloads and raw samples](../benchmarks/metaserver.md#schema11-lock-optimization)

| Priority | Question | Next validation |
|---|---|---|
| 1 | Typed ID ranges permit gaps and out-of-order publication across MS instances. | Monitor refill waits by kind, cold in-transaction grants and catalog commit p99 at deployment concurrency. [Reservation contract](../publish/metaserver.md#namespace-id-reservations) · [Local measurements](../benchmarks/metaserver.md#schema12-blob-id-ranges) |
| 2 | Where do read-open time and database round trips go for the deployed mix of small and large maps? | Compare SDK RPC and direct service latency at the same worker and connection limits. Measure statement preparation, execution, reply encoding and MySQL buffer misses. Consider a compact routing record only if fetching full group bodies dominates. |
| 3 | At the expected physical work rate, do receipts sharing a group still affect foreground latency? | Drive multiple workers against both independent groups and different slots in one group. Track completion p99, foreground p99, oldest due ticket and InnoDB lock waits with durable logging enabled. |

## Chunk Group creation and rotation

On 2026-11-28, the schema-12 review prioritized the shared Chunk and task counters, followed by combining the replay and placement-input reads. The read-open experiment also separates the cost of fetching pages into InnoDB from processing already resident groups. Recheck both paths at the expected rotation rate and database RTT before changing the storage backend. [Critical paths and acceptance criteria](../discussion/metaserver-mysql-scale-review.md#where-the-metadata-critical-paths-differ) · [Buffer pool trials](../benchmarks/metaserver.md#schema12-mapping-buffer-pool)

The production path now allocates the group and its physical identities with one transactional reservation, inserts fresh bindings together, and batches the work for a healthy predecessor. First publication uses the locked Blob's initial revision and empty state to skip the predecessor range. OpenWrite, PrepareChunkGroup and CommitChunkGroup claim their operation receipts by unique key. The MySQL driver preserves a connection-level deadlock diagnostic when the statement has none. [Production measurements](../benchmarks/metaserver.md#group-publication-landed) · [Complexity comparison](../discussion/metaserver-mysql-scale-review.md#chunk-group-complexity-after-batching)

Schema 13 gives Blob, Chunk, work tickets and session identities independent ranges in one typed allocator table. Placement consumes consecutive group and unit IDs from local memory before taking catalog locks. At 32 callers, preparing the next EC_UAW group rose from 181 to 3,026 calls/s. Publication including the predecessor Seal rose from 122 to 131 calls/s and still recorded about one row-lock wait per call. Measure the ordered authority decision separately from the remaining publication work. [Paired measurements](../benchmarks/metaserver.md#schema13-typed-id-ranges) · [Reservation contract](../publish/metaserver.md#namespace-id-reservations)

| Remaining question | Next validation |
|---|---|
| Should the SDK stage a successor before a boundary Append? | Deferred after measuring Prepare, CS Create and Commit. The [SDK writer topic](sdk-writers.md#preparing-one-successor-group) tracks the decision and the conditions for reopening it. |
| How much do ordered decisions and batched group or work writes limit publication after local ID allocation? | Measure per-namespace peak group rotations, with realistic width and healthy versus recovery traffic. Measure ordered revision waits separately from work insertion and the catalog COMMIT. In the single-host PostgreSQL probe at eight callers, the locking read of this key accounted for 2,870 of 3,075 publication retries. [Storage-layer comparison](../benchmarks/metastore.md#schema13-local-backends) |
| Would another metastore improve the deployed mix? | Use the same service API, durable commit and lost-reply tests for a candidate adapter. Repeat with replicated primaries, an out-of-cache dataset and the deployment's read/write distribution. [Single-host engine comparison](../benchmarks/metaserver.md#group-catalog-engines) |

### PostgreSQL priorities after the one-command CreateBlob

Prefer an optimistic catalog operation when MS can verify its assumptions in the transaction that publishes the result. Keep blocking discovery and refill outside that transaction, carry the original operation ID and recheck ownership after waiting.

On 2026-11-30, 4,684 of 4,690 serialization retries on 32-way independent EC_UAW rotations failed on the same namespace decision key. First publication reached 3,995 calls/s and rotation reached 309 calls/s. Ordinary writes to an active group avoid both. [Current measurements](../benchmarks/metaserver.md#postgres-group-operations)

| Priority | Candidate | Status and verification |
|---|---|---|
| 1 | Shorten the transaction that holds the ordered decision key. Save predecessor progress and Seal together. Separately audit whether every safety consumer compares revisions within one group before considering per-group revisions. | Preserve the atomic predecessor EOF, new map, receipt and all work indexes. Verify rollback on a rejected write and replay through another MS. IDs from cached disjoint ranges cannot establish commit order. |
| 2 | Combine receipt lookup and placement inputs for OpenWrite and Prepare. | Merged on 2026-11-30 in `00b4520`. The read transaction ends before selecting disks or waiting for IDs. Tests count both foreground transactions and replay a recorded candidate through a peer while RS is unavailable. |
| 3 | Read a Blob name with one guarded PostgreSQL point lookup. | Merged on 2026-11-30 in `8887acc`. Native tests cover concurrent changes, missing names, schema and primary checks, and corrupt values. |

On 2026-11-30, candidate `e3c28ae` removed the read-only preflight from healthy successor preparation. Local placement and a cached ID span let the registering transaction check ownership, predecessor and the operation receipt together. On a cache miss, it releases the connection before discovery or refill and then rechecks the same operation. A concurrent directory refresh can retire an index. Its last reference is released after the catalog transaction. PostgreSQL regression tests exercise a lost COMMIT reply and a writer fenced during an actual ID-row lock wait. The candidate is awaiting a merge decision. [Paired measurements](../benchmarks/metaserver.md#optimistic-successor-prepare)

The remaining decision concerns predecessor publication. On the merged revision, 4,629 of 4,643 serialization retries at 32 callers were attributable to the namespace decision key. Verify the ordering required by each consumer before changing that key. [Merged revision measurements](../benchmarks/metaserver.md#postgres-group-transaction-counts)

## Physical placement of ID high-water marks

Deferred on 2026-11-29 at `5281f7e`. MS already has one logical reservation contract for Blob, Chunk, task and session IDs. MySQL keeps at most four allocator rows per namespace in a dedicated table. The common schema-version table also serves RS and has its own bootstrap lifetime. In six paired real-MS trials, moving the allocator into catalog keys changed median default Create throughput by −1.9%, with overlapping run ranges and a higher Create p99. [Service measurements](../benchmarks/metaserver.md#allocator-placement)

Reopen when implementing a second production metastore or when deploying a single catalog table materially simplifies operations. Reserve a distinct permanent key per kind, preserve atomic range reservations and retain the separate ordered seal decision. Exclude high-water marks from GC, keep them in the same backup and restore boundary as the catalog, and advance the schema version if the physical format changes. Existing high-water marks use an exact unique-key lock. The first reservation also exercises the absent-key insertion path. Validate concurrent reservations, failed or ambiguous commits and restart before rollout. [InnoDB statement locking](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html)
