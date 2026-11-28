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
| How much of a boundary Append is spent preparing its successor? | Measure PrepareChunkGroup, parallel physical creation, CommitChunkGroup and the first new-group write separately. If preparation dominates, evaluate staging at most one private successor per writer while appending to the current group. Keep activation at the final writer boundary. [Current SDK behavior](../publish/sdk.md) |
| How much do ordered decisions and batched group or work writes limit publication after local ID allocation? | Measure per-namespace peak group rotations, with realistic width and healthy versus recovery traffic. Measure ordered revision waits separately from work insertion and the catalog COMMIT. |
| Would another metastore improve the deployed mix? | Use the same service API, durable commit and lost-reply tests for a candidate adapter. Repeat with replicated primaries, an out-of-cache dataset and the deployment's read/write distribution. [Single-host engine comparison](../benchmarks/metaserver.md#group-catalog-engines) |
