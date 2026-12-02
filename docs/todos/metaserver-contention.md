# MS catalog contention

## Single-MS capacity

### Next MS experiments after deferring disk-local Seal batching

Reviewed on December 2, 2026 at `fcb8aa5`. Disk-local Seal batching is deferred until the
physical Seal queue is revisited. The 100-node qualification still requires 102,400 durable
Seals/s. The following experiments address other costs.

| Order | Where it pays | Experiment and acceptance |
|---|---|---|
| 1. Reclaim scheduling | Even deleting 1% of the full-rate Blob arrivals requires 128 Groups/s. The single-MS prefix queue retired 64 Groups in 20 turns and the suffix queue in 16. | Keep each transaction small. While ready work remains, allow extra bounded retirement turns independently of Session expiry, rotate between Blobs, yield to foreground load and back off on contention. Measure actual space released, oldest ticket and foreground Close p99 under concurrent writers and Deletes. |
| 2. Healthy physical Delete receipts | 32 accepted proofs currently incur 32 transactions. This becomes the next gate as retirement feeds more work. | Batch current UID-bound evidence by Group, commit accepted slots and preserve individual fallback. Verify missing targets, stale generations, replacements, duplicates and uncertain commits with two MS instances. |
| 3. Exact-key deletion | Short Close adds 15 SQL sends for 15 unused private Groups. A 256-Group suffix truncation sends 256 mapping DELETEs. | Delete exact keys per page in the existing transaction and log each actual removal after commit. Test a concurrent append reusing the truncated offset, failed Create outcomes and untouched sibling mappings. |
| Writer-only experiment | With random-looking node and disk IDs, default PG storage used 9.64 KiB per 16-Group OpenWrite replay value. Offline lossless packing used 5.08 KiB. | Compare selective encoding of large decisions with native PG storage on a growing catalog. Measure OpenWrite and replay p99, foreground throughput, WAL/Blob and total relation growth. Preserve the original result byte-for-byte across restart and peer replay. |

The first three experiments are implemented independently on `perf/ms-reclaim-pipeline` and await
maintainer selection. The scheduler at `cff16c9` drains a finite sweep without expanding the
foreground lock budget. `68419c7` reduces 32 healthy physical Delete transactions to one.
`604131e` reduces a 256-Group Truncate from 276 PG sends to 22. The 512-Group backlog exceeded the
128 Groups/s removal budget in both directions with concurrent short Closes. With 6,400 complete
writers paced at 800/s and 1% concurrent Delete, catalog retirement kept pace at 128.22 Groups/s.
Confirming 8,192 physical Deletes took 26.98 s (303.68/s against 1,024/s required). Track time
from enqueuing a Delete to claiming it alongside Seal traffic before qualifying sustained ingress
and reclamation on deployment storage. Writer replay compression and
disk-local Seal packing remain separate experiments. [Results and reproduction](../benchmarks/metaserver.md#reclaim-pipeline)

[Matched command counts, queue progression and replay-value measurements](../benchmarks/metaserver.md#reclaim-and-writer-replay)

### Capacity gate for 100 storage nodes

Reviewed on December 2, 2026 against `5cb35e8`. The target workload creates and closes 800 fresh
4 GiB Blobs/s and generates 102,400 physical Seal decisions/s. Scale the rates by the expected
write duty cycle. Qualify foreground latency, the oldest due work and all maintenance queues
together. A run that drains its physical Seals can still leave closed Sessions awaiting processing.
On 1,600 disks the 8,192-Blob trial accepted 799.09 Blobs/s. At the last Close, 866,048 of
1,048,576 Seal receipts remained. After physical verification, the catalog still held 7,168
maintenance rows for Sessions.
[Sizing model, catalog calls and measurements](../benchmarks/metaserver.md#hundred-storage-nodes)

| Order | Evidence | Next experiment and acceptance |
|---|---|---|
| 1. Healthy Seal claim and completion (deferred) | At 800 fresh Blobs/s, merged main at `d4e831a` confirmed 31,388 slots/s during writes at depth 128 and 42,899 at depth 256 with 1.5 ms CS replies. The target is 102,400/s. A disk request averaged 1.08 slots. The SQL handoff at depth 128 averaged 121 slots per report. Both immediate flushing and a 40 ms interval reduced throughput. | Retain the 10 ms interval. When this experiment reopens, test bounded same-disk aggregation across ready claim pages at fixed depth, preserving Group ownership, per-disk limits and immediate dispatch. Track durable slots/s, oldest ticket and Close p99. The grant, completion and receipt-lock statements are the next SQL candidates. [Matched experiments and SQL attribution](../benchmarks/metaserver.md#physical-seal-bottleneck) |
| 2. Closed writer Sessions | Merged into main at `d4e831a`. One MS admitted 192,000 fresh Sessions over four minutes at 799.992/s. CloseSession p99 was 4.15 ms. All Session bodies and tickets drained after the final grant expired. The collector processes up to 256 Sessions in one transaction and nine sends including pool return. | The two final 100-node bursts saw peak eligible GC ages of 58.7 s and 0.69 s, both within the default idle interval. Track queue age and foreground p99 over multiple lease periods on a mature mixed catalog. Preserve fencing for abandoned owners. [Session turnover and regression coverage](../benchmarks/metaserver.md#closed-session-turnover) |
| 3. Physical Delete and reclaim | A batch of 32 successful Delete replies used 32 transactions. Each catalog tick expands at most four prefix Groups and four detached Groups, with independent caps on the two queues. | Batch eligible Delete receipts by Group with the existing claim generation, revision and UID checks. Advance reclaim in bounded slices while backlog exists, with a foreground budget. Measure logical deletes/s, released Groups/s, physical capacity returned and foreground p99 at a stated deletion rate. |
| 4. Unused grants and suffix Truncate | Using 1 of 16 grants added 15 individual Group DELETEs to Close. A 256-Group suffix cut sent 276 commands, including 256 mapping DELETEs. | Add exact-key batch removal at the transaction boundary. Preserve the retired Group identity when an offset is reused, the per-row post-commit removal log and the separate path for an uncertain physical Create. Compare early Close and large-cut p99 with a full-Blob control. |
| 5. First OpenWrite and grant refill | A first grant of 16 Groups used 22 sends across two transactions. Refill used 26. Each full 4 GiB Blob fits the first grant. A cache-hit Append or PRead uses zero MS SQL. | Revisit batching snapshot reads when foreground admission or latency becomes the bottleneck. Keep Session expiration, operation replay, takeover and the locked commit-time recheck. |

On December 2, 2026, at 800 offered Blobs/s, four claimants completed 43,833–44,776 durable
confirmations/s including drain, compared with 21,297–21,992/s on main. Close p99 increased
from 11.53–12.06 ms to 15.33–15.47 ms. At the last Close, 548,268–570,680 slots still awaited
confirmation. The foreground p99 trade-off was accepted. The 102,400 slots/s full-utilization target
remains open.

On main before the Session change, the paced 128 Blobs/s run drained its physical backlog in 0.88 s
while eligible Session entries grew by 112.2/s. At 320 Blobs/s they grew by 304.0/s. Both rates
matched the 16-entry expiry turn. The Session candidate decouples clean closure from that turn.
At 192 four-GiB Blobs/s, equivalent to 24 full storage nodes, the physical backlog drained in 1.79 s
and subsequent inspection confirmed empty Session and GC queues. At the 100-node offered rate the
Seal backlog at the last Close still exceeded 1.44 million in both final trials. Keep those two acceptance criteria separate.
[Per-disk demand and paced measurements](../benchmarks/metaserver.md#single-ms-disk-budget)

Track writer takeover latency separately when qualifying this change. In the December 2
real-process test, an EC_UAW 4+2 writer died after acknowledging a private prefix. One disk
remained suspended. After the writer lease expired, one run exhausted the 30-second writer-open
budget with `Busy`. Two fresh runs read back the entire acknowledged prefix while the disk
was still suspended, then appended and reopened the Blob after its return. A successful rerun
also saw PostgreSQL reject a Fence receipt transaction with SQLSTATE 40001. The original run
did not retain the per-ticket history needed to attribute its timeout. On recurrence, capture
the active Group's Fence ticket generations, failure counts and eligibility times alongside MS
endpoint discovery before setting a takeover latency target.
[Real-process scenario](../../tests/ut/run_blob_cluster.py) · [Acknowledged prefix and successor checks](../../tests/ut/blob_cluster_test.cc)

The catalog expiry and Group reclaim limits come from the production one-second loop. They are
independent of physical RPC depth. The historical Group-local claimant experiment used 128 disks
and immediate CS responses. The current 1,600-disk workload also needs a real-network run with
slow and recovering disks before setting production worker or connection limits.
[Catalog loop](../../src/metaserver/metaserver.cc) · [Session expiry](../../src/metaserver/lease_closer.cc) · [GC slices](../../src/metaserver/metadata_gc.cc) · [Group-local experiment](../benchmarks/metaserver.md#close-publication-locks)

Long-lived catalogs also retain mutation decisions for replay. At 800 fresh writer lifecycles/s
continuously, CreateBlob, CreateSession, OpenWrite and CloseHandle together add about 276 million
decision records per day. Sustaining that workload over a day requires space
reclamation. Exercise aged data, WAL, vacuum and index size in the capacity gate. Expiring decisions
requires an enforceable replay horizon across MS failover. [Metadata retention](metastore-retention.md)

**2026-12-02, confirmed private Sync on `afa47fe`.** Two matched PostgreSQL trials published 16 Groups in one
Sync for each of 2,048 independent writers. The row-locked path completed 1,929–1,956 publications/s, with zero
Sync Busy/Conflict replies. The previous path completed 226–227/s. Each arm subsequently verified all 262,144
physical slots per trial. Track physical completion separately from foreground publication when sizing the
worker. [Batch publication and mixed-load CPU](../benchmarks/metaserver.md#private-sync-capacity)

**2026-12-02, experiment on `f485335`.** Guarding a confirmed private Close by the operation,
Blob, Session and granted Group rows removed 20,805 Close Busy/Conflict replies in 2,048 lifecycles
at 96/s. The experimental first-writer path is confined to pristine private Blobs. One outstanding healthy
Seal receipt page can overlap the next claim. On the 128/s workload this raised whole-run confirmations
from 9,296 to 14,135 slots/s. Main includes the overlapping receipt page. A short unpaced 64-worker run showed
a higher Close p99 with receipt overlap. The write-burst ceiling still exceeds durable drain capacity.
At 80 workers MS and PG occupied about 25 out of 32 logical CPUs on average.
[Controlled runs and CPU windows](../benchmarks/metaserver.md#close-publication-locks)

| Next experiment | Acceptance criterion |
|---|---|
| Guard the confirmed private writer at Sync and Close | Implemented on main. Reopen if a verified grant prefix requires retries for unrelated Blobs, a reader observes a partial publication or a replay duplicates physical work. [Close results](../benchmarks/metaserver.md#synchronized-close-capacity) · [Sync results](../benchmarks/metaserver.md#private-sync-capacity) |
| Grant the first private writer under row locks | Implemented on main. At 96 fresh Blobs/s both builds sustained the load. At saturation the grant improved foreground throughput by 18.9% while Close p99 rose from 25.2 to 29.6 ms. Monitor grant contention and Close p99 together. [Matched comparison](../benchmarks/metaserver.md#first-openwrite-review) |
| Reduce the 128 per-slot tasks inserted by a 16-Group Close | Compare a durable per-Group Seal intent and deferred expansion with the existing slot rows. Preserve per-slot authority, target UID, missing-bit retries, generation checks, crash replay and GC. Measure WAL/Blob, foreground p99, verified slots/s and maximum overdue age. |
| Make Group-local physical SQL concurrency production-ready | A 16-claimant prototype improved whole-run confirmation from 21,252 to 83,127 slots/s while Close p99 rose from 36.55 to 42.32 ms. Bound the idle and failed-claimant cost, aggregate per-disk admission and metrics, then test two MS processes, a failed disk and a returning disk. Review the latency budget before selecting a worker count. |
| Verify deployment capacity | Compare sustained arrivals against the rate of confirmed slots on a storage-backed PostgreSQL primary and real SPDK AIO disks. Record the oldest due ticket, foreground p99, CPU on MS and PG, and vacuum cycles. |

**2026-12-02, main `b528268`.** Eight foreground RPC workers sustained 55,187 empty Blob Creates/s.
At 96 logical 4 GiB Blobs/s, 43,503 of 44,825 foreground Busy/Conflict replies came from CloseHandle.
The last Close left 519,456 Seal tickets outstanding. During drain the coordinator spent 20.47 s
claiming, 0.12 s executing against simulated disks, and 21.62 s recording results. First profile the
shared catalog writes in CloseHandle under a paced load. Compare a pressure policy informed by real
pool waits and due age against the current occupancy rule. Then test overlap of independent claim and
receipt transactions on separate connections, keeping Group ordering and generation checks. Track
Close p99, confirmed slots/s and backlog at the last Close together. The single-disk SPDK AIO check
verified all 3,072 initial Seals. Revisit parallel execution within one packet if a real disk with
foreground Append shows physical execution dominating. [Measurements and samples](../benchmarks/metaserver.md#ms-rpc-observability)

**2026-12-01, main `0d0d332`.** An ordinary physical Seal uses two database transactions, one to claim
work and one to validate the CS reply and update the Group and task. Each transaction can serve many Seals.
The production coordinator serializes these transactions on a single SQL session. While it drained a burst,
the entire PG instance used 0.87 of eight cores. An isolated four-session test of the same receipt logic
achieved 3.74 times the one-session rate on disjoint Groups. [Measured capacities and scope](../benchmarks/metaserver.md#single-ms-pg-capacity)

1. Attribute aborted work and admission separately at 64 and 96 logical 4 GiB Blobs/s. Two 96/s runs
   logged more than 45,000 PG serialization failures each. About 94% occurred in the shared catalog
   UPSERT statements, which serve several operations. Count attempts, commits and serialization aborts
   by MS method and operation ID. Sample the time waiting for a foreground PG connection, the oldest
   physical ticket, yield count and Close p99. The existing rule senses pool occupancy and grants up
   to 32 tickets every 250 ms during pressure. Test a bounded minimum grant driven by due age and pool
   wait against the same single-session worker and measure the effect on SQL retries.
2. Keep a single owner for dispatch, per-disk limits and due-index traversal. First overlap one pending
   receipt transaction with the next claim, using a separate bounded SQL session. Then compare two and
   four concurrent receipt batches. Route overlapping Group updates in order within this worker. Keep
   generation, UID, decision revision, EOF checks and atomic Group/task updates across MS instances.
   At 96 Blobs/s the required 12,288 Seals/s already exceed the 11,833/s measured during the isolated
   drain of that run. Repeat the paced workloads and record committed slots/s, foreground p99, database
   cores and serialization retries before selecting a concurrency limit.
3. The standalone MS now starts eight foreground RPC workers, matching the default foreground PG pool size.
   Deployments can override the worker count with `--rpc-workers`. The historical mixed benchmark used
   32 RPC workers. Production metrics now distinguish RPC outcomes by operation, PG slot waits and
   transaction rejections by pool, and committed physical claims. Use these during a mixed-load run
   before changing the listener model. Each SDK metadata call also opens a TCP connection and the listener closes it after
   the response. Measure connection setup, RPC queue wait and PG pool wait separately before proposing
   connection reuse. A persistent idle connection must not monopolize one of the listener workers.
   [Server executable](../../tools/metaserver.cc) · [Listener](../../src/common/control_listener.cc) · [Control transport](../../src/client/native_root_transport.cc)

Before adopting concurrency, exercise duplicate and late receipts, a partial page of successes, two MS
instances touching the same Group, and a lost commit reply. Require the same durable facts and bounded
foreground latency with real disk delays. Use the unmodified production scheduler for the final throughput
comparison.

## Other work after the three task families landed

On 2026-12-01, main advanced to `4f81508`. PostgreSQL schema 28 stores physical work, catalog maintenance
and metadata GC in three task families. Close reserves its operation receipt before publishing work. Group
retirement reads and validates Groups in batches, and GC limits payload prefetch. The table records the
remaining proposals from that merge. The investigation above reopens single-MS capacity.
[Task ownership](../discussion/metaserver-task-tables.md) · [Mainline benchmark](../benchmarks/metaserver.md#task-family-catalog)

| Priority | Observed bottleneck | Experiment when work resumes |
|---|---|---|
| 1. Ordinary physical Delete receipts | Completing 288 Deletes took 0.945 → 1.125 s. Single-item receipts use a general bulk upsert. | Compare a state-only update for a healthy, UID-bound Delete. Validate the generation, binding and Group decision in the same transaction. Measure receipt SQL time and the whole Truncate-to-GC run. |
| 2. Seal backlog on one MS | After the last foreground Close, the mainline candidate drained 8,775 Seals/s versus 9,843 before the change. Adding unconditional ID bounds in `8123383` helped one MS, but reduced two-MS whole-run throughput by 8.3%. | Compare exact-ID lookups and bounds selected by ID density. Exercise contiguous receipts and receipts spanning multiple allocator ranges on one, two and four MS instances. Track Close p99 alongside drain rate. [Deferred experiment](../benchmarks/metaserver.md#seal-id-range) |
| 3. Contended Close retries | Early receipt reservation reduced repeated bulk inserts. A serialization retry can still repeat part of a Group publication. | Measure retry counts, WAL and foreground p99 under sustained concurrent publication. Revisit transaction ordering if repeated work limits the deployment's target. |
| 4. Sustained capacity | Four MS instances confirmed 10,482 Seals/s in a short burst against tmpfs PostgreSQL with simulated disks. | Repeat at a paced offered load on deployment storage with real disk latency. Track the oldest pending ticket, foreground p99 and backlog growth through vacuum cycles. |

## Earlier investigations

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

On 2026-11-30, a command-level audit of `e3c28ae` found 13,651 of 13,674 serialization failures at the namespace decision read during 576 independent 32-way publications. Keeping 21 commands while distributing only the diagnostic Seal counter over 64 keys raised median throughput from 311 to 1,411 publications/s. The first production design to evaluate is a persisted Group-local generation issued by MS, paired with the existing Group identity. The SDK already supplies a stable operation ID for receipt replay. Gate a scope change on equal numeric revisions across different groups, fencing late completions, rollback and recovery. Independently, retaining predecessor progress until Seal removed one upsert and raised 32-caller throughput from 305 to 338/s. Both changes remain experimental. [Command trace, experiments and acceptance criteria](../benchmarks/metaserver.md#postgres-group-command-audit)

On 2026-11-30, experimental revision `a5c86c1` moved the counter into the owning Group record and bound repair authorization to the namespace and group. At 32 callers, independent UAW successor publications rose from 310 to 1,874/s, with P99 falling from 463 to 60 ms. Healthy rotations now use 14 Prepare and 19 Commit commands. Single-caller UAW Prepare ran 24–26% slower across two A/B sets. Compare transport command times, CPU cost of group encoding and database wait events at concurrency one before adopting this branch as a general latency improvement. [Rotation results and statement breakdown](../benchmarks/metaserver.md#group-local-decisions)

The next candidate is to validate predecessor progress and candidate bindings in memory, then write the predecessor once at Seal. Exercise a rejected binding, failover after COMMIT, and stale ownership before considering a savepoint-free group fast path. Independently measure combining the final authority check with the receipt write. A shared schema lock acquired at entry lasts through COMMIT. The primary and durability check must still cover configuration changes while the transaction waited. [Real PostgreSQL regression](../../tests/ut/postgres_metastore_test.cc)

### Foreground and physical-worker capacity

The 4+2 UAW trial on `5f3cd2f` recorded 1,655 successor publications/s with 32 callers. One physical worker drained 102–208 Seal tickets/s with mock CS receipts across six runs. The sizing target assumes 128 SSDs rated at 3 GiB/s each with 512 KiB physical I/O. Validate mixed foreground and real CS Seal incrementally toward 1,024 group publications/s and 8,192 Seal completions/s. Measure ready-queue age and the slowest dependency before sizing the worker pool. Investigate OpenWrite independently. All three 32-caller trials had P99 above 1.8 s, compared with about 136 ms at eight callers. [Capacity model and raw samples](../benchmarks/metaserver.md#uaw4-2-capacity)

On 2026-11-30, single-host MS RPC trials at `1cbecd1` measured 1,224 OpenWrite/s with P99 45.5 ms at 32 clients under default host settings. The earlier two-service probe's 1.8 s OpenWrite P99 did not recur under this configuration. In the full 4 GiB workload one MS completed 40.24 foreground Blobs/s against a target of 64/s. Counting all durable physical receipts, it completed 187.7 Seals/s against 8,192/s, a 43.6× gap. Measure time in claim and receipt transactions and their contention by Group before selecting batch sizes or increasing worker concurrency. [Single-MS evidence](../benchmarks/metaserver.md#single-ms-uaw4-2)

### Physical Seal after Close

The first implementation on 2026-11-30 used writer-assisted Seal. Clean Close commits the final map, EOF, idle session retirement and durable tickets together. On receiving the committed decision, the SDK schedules bounded per-disk batches and returns to the caller. Each registered disk confirms its own completed slots. The MS worker claims outstanding tickets after the first claim expires. Same-Group completions serialize on one exact Group row and retain sibling confirmations. [Protocol and failure handling](../publish/metaserver.md#physical-seal-and-freeze-execution) · [Single-SDK throughput](../benchmarks/blob-foreground.md#concurrent-writers)

The real-process regression suspends a target disk after Append succeeds, closes the Blob, kills the SDK and restarts the disk. It requires MS to finalize the original UID and a fresh reader to reproduce the published bytes. Keep the single-SDK concurrency sweep as a regression check on foreground latency while many independent Blobs close. [Cluster chaos](../../tests/chaos/cluster_chaos.py)

Disk placement limits the benefit of coalescing within a single Close. At `2f97550`, a local placement-only probe selected 16 EC_UAW 4+2 Groups for each of 4,096 Blobs on eight healthy nodes with 16 disks each. The 128 Seals per Blob spanned a mean of 82.46 distinct disks, P50 82 and P99 91. One batch per destination would save roughly 36% of the individual RPCs on average. This estimates request count. The probe used Blob IDs `{7401, i}` for `i=1..4096` and called `Select(8, Seed(blob, {1, 16*i + j}), ...)` for each Group index `j=0..15`, with all disks eligible. [Placement policy](../../src/metaserver/placement.cc)

Reopen transport tuning when real storage and multi-host measurements show sustained expired tickets or foreground stalls. Record per-disk queueing and receipt-transaction latency alongside physical IOPS. [Earlier preconnected transport samples](../benchmarks/samples/metaserver/7b8f39b-preconnected-seal.csv)

On 2026-11-30, the 128-disk control benchmark at `5f54c94` reached 3,158 durable Seals/s at 16 concurrent writers. Two longer 32-writer runs exceeded a foreground deadline. Instrument foreground worker wait, RS session lookup and the PostgreSQL receipt transaction separately. Compare bounded report concurrency and shared-Group update contention at fixed offered load, then exercise multiple MS instances against one primary. Track Close P99, foreground failures, completed receipts and oldest eligible ticket together. The nominal gate is 8,192 receipts/s at 64 four-GiB Blob lifecycles/s. [Capacity report and trial data](../benchmarks/metaserver.md#writer-seal-capacity)

The `d00c2f9` storage comparison isolated MS catalog access. At 32 RPC workers, eight connections and 16 callers, one MS reached 5,953 confirmations/s with disk PostgreSQL, 6,508/s on tmpfs and 33,059/s with the volatile test catalog. Keep the disk-session check, UID, generation and post-commit acknowledgement intact when testing cross-disk receipt batching. Compare Group row updates per committed slot, transaction retries, Close P99 and oldest eligible ticket at a fixed offered rate. Recheck the 8,192/s target on a persistent primary with an existing catalog and a second MS before changing service defaults. [Controlled comparisons and raw evidence](../benchmarks/metaserver.md#ms-postgres-capacity)

The independent MS-worker candidate at `ad8343e` removes the SDK dispatch and the CS report queue. A due-time index identifies the exact unfinished slots. Each worker claims one bounded page, batches decisions by disk and merges accepted confirmations by Group. The regression suite checks atomic Close, partial replies, takeover of expired claims, concurrent MS commits and recovery of the original local UIDs after every CS and both MS instances restart. With 384 Blobs the candidate reached 1,783 confirmed slots/s and a 21.39 s sampled queue age. Disk push reached 6,203/s on the same catalog workload. Revisit claim and completion throughput before selecting this path for the 8,192/s target. [Benchmark and acceptance criteria](../benchmarks/metaserver.md#worker-owned-seals)

## Physical placement of ID high-water marks

Deferred on 2026-11-29 at `5281f7e`. MS already has one logical reservation contract for Blob, Chunk, task and session IDs. MySQL keeps at most four allocator rows per namespace in a dedicated table. The common schema-version table also serves RS and has its own bootstrap lifetime. In six paired real-MS trials, moving the allocator into catalog keys changed median default Create throughput by −1.9%, with overlapping run ranges and a higher Create p99. [Service measurements](../benchmarks/metaserver.md#allocator-placement)

Reopen when implementing a second production metastore or when deploying a single catalog table materially simplifies operations. Reserve a distinct permanent key per kind, preserve atomic range reservations and keep lifecycle revisions scoped to their owning Group. Exclude high-water marks from GC, keep them in the same backup and restore boundary as the catalog, and advance the schema version if the physical format changes. Existing high-water marks use an exact unique-key lock. The first reservation also exercises the absent-key insertion path. Validate concurrent reservations, failed or ambiguous commits and restart before rollout. [InnoDB statement locking](https://dev.mysql.com/doc/refman/8.4/en/innodb-locks-set.html)

On 2026-11-30, schema 19 moved deletion diagnostics to the MS log after confirmed commit and database connection release. The one-slot receipt now issues 11 commands. Three tmpfs trials put the locking Group read at 50–57% of PostgreSQL Execute time. Contention between receipts for the same Group remains the next question. [Receipt measurements](../benchmarks/metaserver.md#seal-process-log)

## Separate claim cost from result recording

Initial investigation on 2026-12-01. In the three worker runs at `679dbc6`, claiming consumed the most accumulated coordinator time. A separate two-Group PostgreSQL test at `9a4e586` showed that a shared lock wait on one Group can hold every Ready key selected in the same page until commit. Physical claims and results share the main SQL pool. Each successful ordinary Seal also removes two Ready keys and logs both at INFO after commit. Measure pool checkout, locked reads, lease writes, commit and log emission at the same offered load. Compare foreground Close P99, confirmed slots/s and due age before changing batching or connection budgets. [Worker ownership review](../discussion/metaserver-background-work.md) · [Benchmark and raw samples](../benchmarks/metaserver.md#range-worker-capacity)

### Indexed background claims and foreground priority

Implemented and measured on 2026-12-01 at `77f9687`. The worker walks a finite Ready range, skips locked task and Group dependencies and persists ordinary Seal proofs in bounded batches. Independent physical and catalog connections protect foreground admission. The next capacity gate is sustained Close traffic on several MS processes sharing one primary, with a growing due queue and mixed slow disk responses. Track foreground P99, due age, physical completions per second and primary CPU together. [Worker design](../discussion/metaserver-background-work.md) · [Local measurements](../benchmarks/metaserver.md#background-claim-capacity)

At 40 Blob lifecycles/s, the final worker completed 5,096 physical confirmations/s and left a median of 593 tickets at the last foreground reply. Under an unpaced burst, result recording consumed more accumulated coordinator time than claiming. First measure two and four MS processes on the same PostgreSQL primary at matched arrival rates. If confirmations scale while Group conflicts and foreground Close P99 stay bounded, test overlapping a bounded receipt commit with the next independent claim. Keep all updates for one Group ordered and retain generation checks when multiple workers share a decision. At 128 callers, also measure cold PG connection setup and steady-state service separately before increasing foreground connection limits. [Paired trials and CPU screens](../benchmarks/metaserver.md#background-claim-capacity)

On 2026-12-01, `94fe8e9` moved physical packets onto one Photon owner with a default of 128 outstanding packets. At 20 ms per CS reply, 4,021 Seals/s completed. At 40 offered Blobs/s, Close p99 reached 16.6 ms versus 15.2 ms on the native baseline. Compare foreground Close transaction time with claim and receipt statement timings under production RTT and disk fan-out before changing the SQL concurrency or receipt batch limit. [Measurements](../benchmarks/metaserver.md#photon-physical-scheduler)

On 2026-12-01, `5607d34` tested one, two and four independently registered MS instances sharing one namespace on a tmpfs PostgreSQL primary. At equal total dispatch depth, foreground pool size and RPC workers, median burst completions rose from 4,468 to 7,095 to 9,761 Seals/s. Median drain-only PG usage rose from 0.94 to 2.71 cores. Keep the explicit per-MS limit at 128 by default. The next foreground experiment should attribute bulk catalog INSERT rows, WAL bytes and serialization retries to Group publication and ticket creation on persistent PG. For a single MS with a sustained backlog, compare the current serial path with one outstanding receipt transaction overlapping the next independent claim. Preserve same-Group ordering and claim-generation validation. Measure Close p99, oldest pending ticket, duplicate or missing receipts and CPU at a fixed arrival rate. [SQL profile and shared-catalog results](../benchmarks/metaserver.md#postgres-ms-attribution)

### Single-MS SQL transport and batch shape

**2026-12-01 decision.** `f79e271` adopted three fixed bindings for bulk catalog INSERT and UPSERT. The two named plans belong to each physical PG connection. In the repeat of five burst pairs, one MS improved foreground Blob throughput by 19.3% and whole-run confirmations by 13.3%. A warm, nonempty claim now takes nine exchanges. The lease UPSERT, the due Ready scan and the Work lock read occupied 45.8%, 22.4% and 11.8% of claim-only PG stage time in two drain profiles. [Paired runs and claim profiles](../benchmarks/metaserver.md#prepared-kv-claim)

**Next review.** Combine checked removal of old Ready keys and publication of the next lease in one SQL exchange. Measure one, sparse and full pages, WAL bytes per successful claim, foreground Close p99 and due age. A mismatch must roll back the page. Reproduce a hot Group, a locked Work row, stale generations and a lost commit response before adoption. The secondary candidate is stable array binding for exact-key lock reads and deletes. Measure index use at small and large cardinalities. An idle-only due probe addresses the separate six-exchange empty poll. [Current claim and evaluation criteria](../discussion/metaserver-background-work.md#claiming-one-ready-page-on-postgresql)

Before adoption, `711e831` and experimental revision `f3e9a5b` were measured on 2026-12-01. A normally populated baseline claim executed ten PG commands and a healthy proof batch executed nine, including pool return. Named statements after every reset reduced whole-run throughput by 4.2%. With reusable sessions and fixed-shape writes, the incremental gain from adding named statements was 0.9%. The array-only comparison isolated binary binding from session reset and plan caching. [Per-mode measurements](../benchmarks/metaserver.md#postgres-prepared-physical)

The independent array-only A/B kept normal session reset and improved foreground Blob throughput by 15.2%, whole-run durable confirmations by 9.3% and pure drain by 0.8%. Pending review, combine checked Ready removal and catalog UPSERT in each nonempty transaction. Verify all-or-nothing behavior on missing keys and lost COMMIT replies. Compare one versus two concurrent database pages in a single MS on the same primary. Record time spent in the foreground-pressure state, where admission is capped at 32 tickets per 250 ms. Preserve foreground admission, bounded batches, claim generations, disk bindings and same-Group proof merging. Measure a PG-only control with the same catalog rows, indexes, locks and synchronous commits across multiple sessions. Compare that plateau with one MS at increasing database parallelism. Require more durable Seals/s, bounded backlog under fixed arrivals and stable foreground Close p99 before selecting defaults. Empty probes and receipt-read pipelining can be evaluated independently. [Command map and design constraints](../discussion/metaserver-background-work.md#postgresql-commands-for-an-ordinary-seal)
