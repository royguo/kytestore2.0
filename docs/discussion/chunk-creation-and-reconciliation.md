# Blob creation, writable Chunks and reconciliation

This proposal covers the replicated Blob write path. The single-node ChunkServer can create a caller-specified Chunk ID, describe a local instance and install a missing sealed replica. The distributed placement protocol and its writer-generation fields are proposed. [Local creation](../../src/chunkserver/local_chunk.cc) · [Replica descriptor](../../include/kytestore/client/types.h) · [MetaServer design](metaserver-api-and-mysql.md)

## Creating a named empty Blob

A design that combines object creation with write-open can commit the name, object, writer and first placement together, then create physical replicas in parallel. A metadata-only create can also publish an empty object. KyteStore exposes separate `CreateBlob` and `OpenBlob(Append)` calls. A successful Create returns a stable ID and makes a zero-length Blob discoverable, including when no data disks are available. The first write-open acquires the writer and selects disks. [SDK contract](blob-sdk-api.md) · [Catalog interface](../../include/kyte/meta/client.h)

```text
SDK          CreateBlob(name, capacity, policy, internal operation ID) -> MS
MS           take a Blob sequence from its committed local ID range
MySQL        begin -> claim operation -> insert Blob -> bind first name -> commit
SDK       <- BlobId

SDK          OpenWrite(BlobId, session) -> MS
MS           select eligible disks -> commit writer epoch and first plan -> SDK
SDK          CreateChunk on CS A, B and C in parallel -> verify each instance and cache its UID
Application  OpenBlob(Append) returns a ready writer
SDK          Append with the expected offset on A, B and C in parallel -> application
```

With the namespace known, an ID range available and pooled connections, an uncontended Create costs one SDK-to-MS round trip, three row inserts and one database commit. Unique indexes enforce the operation ID and first name. Each MS replenishes its own nonoverlapping ID range before exhaustion. A lost reservation reply can leave unused IDs. Cold cluster discovery, connection setup and range refill are separately measurable. `capacity_bytes` is a logical limit. There is no Chunk row, writer lease, RS call or CS I/O inside Create.

Claim the operation by its namespace and ID, recording the method, digest of the exact name/capacity/policy and prospective result. A no-op `ON DUPLICATE KEY UPDATE` returns one affected row for a new key and zero for an existing one with the current connector flags. On replay, read the original result under that key and compare the digest. This still returns the original ID after the name has moved. A reused operation ID with different arguments returns `Conflict`. For a new operation insert the object and claim the name with the same no-op duplicate rule. If the name is occupied, remove the private, uncommitted candidate object, record `AlreadyExists` for that attempt and commit. The existing binding stays intact. The success path performs three writes and one commit. [Affected-row semantics](https://dev.mysql.com/doc/refman/8.4/en/insert-on-duplicate.html)

The metastore session rejects COMMIT after any failed statement. The no-op duplicate rule lets expected name and operation conflicts complete inside one committable transaction. Real SQL errors roll the transaction back, and a deadlock can be retried with the same operation ID and remaining budget. A possibly successful COMMIT with an unresolved result maps to `OutcomeUnknown`. The current connector obtains the affected count from each statement and prepares and closes the statement for each execution. [MysqlSession implementation](../../src/metastore/mysql/session.cc) · [Storage model and lock ordering](metaserver-api-and-mysql.md#key-transactions) · [InnoDB error handling](https://dev.mysql.com/doc/refman/8.4/en/innodb-error-handling.html)

An application that immediately writes a freshly created ID makes two successive MS calls, CreateBlob and OpenWrite, before preparing the replicas. This is the cost of allowing a different process to acquire the first writer. Choosing a writer during ordinary Create could block that process. Measure create-to-first-write as well as isolated Create latency.

An experiment using the production metastore connection pool exercises the transaction with durable redo and binlog, including the operation and reverse-name indexes. It checks all committed objects, repeats a create after the name has moved, and replays an original name conflict after the name becomes free. [Measurements and reproduction](../benchmarks/metaserver.md#metaserver-create)

## Opening or rotating a writable Chunk

| Step | Owner | Result |
|---|---|---|
| Record the placement | MS | During `OpenWrite` or `AddChunk`, assign a fresh, cluster-unique Chunk ID and the next per-Blob index. Commit the base offset, profile, writer epoch, plan revision and node/disk/slot assignments. A rotation also adopts the previous tail's actual length in this transaction. An operation retry retrieves the same decision. |
| Create the local instances | SDK and CS | Resolve or reuse the target connections and send Create in parallel. Each target persists the local creation and the plan generation, and returns its descriptor or serves a descriptor lookup. The SDK verifies the plan and caches the independent local UID of each replica. |
| Use the assigned Chunk | SDK | After all three target instances are ready for Replica3, allow ordered appends with the expected offset, UID and writer epoch. The SDK can read or write the planned Chunk directly. A reader needs evidence of a readable byte range before serving it. |
| Reconcile the observations | CS and MS | Persist confirmed instance bindings through sparse writer progress, a segment transition or a versioned inventory report. The MS can recover the original plan and query its disks even if the writer exited before reporting any UIDs. |

An empty Blob can exist without a Chunk. Reopening a closed Blob for append creates a fresh tail, including when its predecessor closed at a short length. The new segment starts at the logical length adopted for the predecessor. Placing a segment does not advance the adopted byte count. Replica3 requires three distinct nodes and all three target instances. The initial acceptance scope covers replicated Blobs. EC unit placement, write acknowledgements and unaligned tail transitions require their own protocol. [SDK flow](blob-sdk-and-metaserver.md)

MS can choose from a bounded, recently refreshed cache of eligible RS disks before starting the write-open transaction. A cold or expired route may add a lookup. CS still applies local space and health admission. The first nonempty Append can go directly to the ready CS replicas. The application pays cold preparation at write-open. The elapsed time for a round of parallel creates follows the slowest required replica. Today's local Create RPC returns status only, so the SDK also needs a parallel descriptor lookup to bind UIDs. A future distributed Create response should include the descriptor and creation generation on a fresh success. After an ambiguous response the SDK must still reconcile with the assigned disk. If one disk is slow or the writer exits after partial creation, the Blob remains discoverable. The same internal open attempt retries its existing plan within its deadline. An abandoned writer is handled by lease recovery. Old physical Seal work can proceed alongside new physical creation once MS has adopted the old boundary. [Current Create RPC](../../src/client/chunkserver_client.cc) · [Header, space admission and lifecycle journal](../../src/chunkserver/local_chunk.cc)

## Preparing a successor during sustained appends

The defined v1 `AddChunk` first adopts the actual confirmed length and commits the next placement. The SDK then creates its replicas. This keeps normal same-segment appends at zero MS calls. A boundary-crossing append can still wait for both the MS decision and physical creation. Calling AddChunk early would adopt a short tail and change the writer's logical boundary.

For long-lived writers, the proposed optimization is one optional, background `PrepareNextChunk` per active tail. This extension is a design proposal. The current internal interface has 21 SDK-to-MS methods. The baseline can be measured with `OpenWrite` and `AddChunk`.

| When | Proposed behavior |
|---|---|
| The active tail approaches its limit and the Blob has capacity beyond it | Start one bounded background prepare on the existing SDK runtime. Persist a fresh Chunk ID, owner epoch, predecessor key, target slots and placement revision. Delay assigning the successor's absolute start until the real predecessor length is known. Under concurrency, retries return the same candidate. |
| The current Chunk continues accepting appends | Create a thin empty instance on each candidate disk in parallel. Verify each descriptor and local UID. The candidate stays out of read views, EOF, ordinary writes and acknowledged progress. Preparation errors affect the candidate only. |
| The writer reaches a boundary | Drain the old acknowledgements, then call AddChunk with the actual boundary, candidate ID and matching instance evidence. In one transaction verify the owner, predecessor, placement and capacity, adopt the predecessor and activate exactly one successor. Only this decision sets the new Blob offset. Return activation evidence that the first append can carry to each CS. A prepared CS instance must persist its creation generation and enforce activation, including after restart. Its local UID and expected offset alone cannot authorize the first data write. |
| A candidate is late, stale or abandoned | Normal AddChunk remains available. Resolve an unknown activation using the same operation ID before choosing another successor. Close, writer loss, Sync, truncation and delete retire incompatible reservations. Reclaim by Chunk ID, observed UID and decision version after rechecking authority, including instances reported after retirement. Retiring a reservation never changes adopted EOF. |

Put the lookahead on active writers with data queued or demonstrated throughput. Use outstanding bytes plus recent append throughput times measured preparation p99 and a safety margin to choose a trigger. At 1 GiB/s, 10 ms of lead covers 10.24 MiB. This is a sizing example. Bound in-flight creates per writer, process and disk, and give foreground work priority. Skip an empty or idle writer and a tail with no remaining Blob capacity beyond it. An unused thin instance still costs a header, journal, metadata and some physical space on each disk.

Even with all candidates ready, a boundary-crossing call waits for the authoritative AddChunk commit and its data acknowledgements. In a healthy pipeline its extra preparation wait is approximately `max(0, preparation_time - overlap_time)`. A slow disk, an early Sync, or an abrupt burst can exceed the lead. Measure cold write-open, first append, same-segment append and crossing append separately. Count ready-candidate hits, wait for the slowest CS, MS commit time, abandoned reservations, disk Busy and user-visible p99. Run against a sustained writer, many small empty Blobs, a slow replica and a writer crash on each side of activation. Verify returned offsets and the unique active successor after restart. [Historical single-disk Create measurements](../benchmarks/chunkserver-io.md#chunk-costs)

## Reconciling an interrupted create

| Observation | Action |
|---|---|
| An assigned disk reports `NotFound` | Recheck the current writer and placement, then retry creation on that disk if still authorized. A local miss has no bearing on the Blob's earlier sealed prefix. |
| Create timed out or returned `AlreadyExists` | Query the bound disk. Match the unique Chunk ID, persisted creation epoch and plan, slot/profile, capacity, health and any previously bound UID. An empty unsealed replica can finish initialization. A nonempty replica may contain successful writes and must enter tail reconciliation if the writer's progress is unknown. A conflicting instance stays out of the plan until resolved. |
| The placement response was lost, or the SDK exited after partial creation | Query or retry the original operation. The durable plan identifies every assigned disk. A subsequent writer must resolve this tail or establish that it was never written before replacing it. It cannot assume that a missing report establishes zero length. |
| A stale Create arrives after its placement was abandoned | Keep the retired plan and track late inventory. Verify the authoritative decision and retire an extra physical instance by its own UID. Never reuse the logical Chunk ID. A timeout or one missing observation cannot authorize removal. |

Known-Chunk reconciliation uses a targeted descriptor query. Discovery of unexpected Chunks also requires bounded, paginated disk inventory and a monotonically ordered scan generation. Heartbeats provide disk identity and liveness. Querying an extent's current placement, adopting its content after a failed writer and reclaiming abandoned instances have independent completion conditions. [Internal Client operations](../../include/kyte/internal_chunk_client.h) · [Membership](../../include/kyte/chunkserver_membership.h)
