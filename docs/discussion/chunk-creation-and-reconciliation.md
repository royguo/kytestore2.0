# Chunk creation and reconciliation

This proposal covers the replicated Blob write path. The single-node ChunkServer can create a caller-specified Chunk ID, describe a local instance and install a missing sealed replica. The distributed placement protocol and its writer-generation fields are proposed. [Local creation](../../src/chunkserver/local_chunk.cc) · [Replica descriptor](../../include/kytestore/client/types.h) · [MetaServer design](metaserver-api-and-mysql.md)

## Opening or rotating a writable Chunk

| Step | Owner | Result |
|---|---|---|
| Record the placement | MS | During `OpenWrite` or `AddChunk`, assign a fresh, cluster-unique Chunk ID and the next per-Blob index. Commit the base offset, profile, writer epoch, plan revision and node/disk/slot assignments. A rotation also adopts the previous tail's actual length in this transaction. An operation retry retrieves the same decision. |
| Create the local instances | SDK and CS | Resolve or reuse the target connections and send Create in parallel. Each target persists the local creation and the plan generation, and returns its descriptor or serves a descriptor lookup. The SDK verifies the plan and caches the independent local UID of each replica. |
| Use the assigned Chunk | SDK | After all three target instances are ready for Replica3, allow ordered appends with the expected offset, UID and writer epoch. The SDK can read or write the planned Chunk directly. A reader needs evidence of a readable byte range before serving it. |
| Reconcile the observations | CS and MS | Persist confirmed instance bindings through sparse writer progress, a segment transition or a versioned inventory report. The MS can recover the original plan and query its disks even if the writer exited before reporting any UIDs. |

An empty Blob can exist without a Chunk. Reopening a closed Blob for append creates a fresh tail, including when its predecessor closed at a short length. The new segment starts at the logical length adopted for the predecessor. Placing a segment does not advance the adopted byte count. Replica3 requires three distinct nodes and all three target instances. The initial acceptance scope covers replicated Blobs. EC unit placement, write acknowledgements and unaligned tail transitions require their own protocol. [SDK flow](blob-sdk-and-metaserver.md)

## Reconciling an interrupted create

| Observation | Action |
|---|---|
| An assigned disk reports `NotFound` | Recheck the current writer and placement, then retry creation on that disk if still authorized. A local miss has no bearing on the Blob's earlier sealed prefix. |
| Create timed out or returned `AlreadyExists` | Query the bound disk. Match the unique Chunk ID, persisted creation epoch and plan, slot/profile, capacity, health and any previously bound UID. An empty unsealed replica can finish initialization. A nonempty replica may contain successful writes and must enter tail reconciliation if the writer's progress is unknown. A conflicting instance stays out of the plan until resolved. |
| The placement response was lost, or the SDK exited after partial creation | Query or retry the original operation. The durable plan identifies every assigned disk. A subsequent writer must resolve this tail or establish that it was never written before replacing it. It cannot assume that a missing report establishes zero length. |
| A stale Create arrives after its placement was abandoned | Keep the retired plan and track late inventory. Verify the authoritative decision and retire an extra physical instance by its own UID. Never reuse the logical Chunk ID. A timeout or one missing observation cannot authorize removal. |

Known-Chunk reconciliation uses a targeted descriptor query. Discovery of unexpected Chunks also requires bounded, paginated disk inventory and a monotonically ordered scan generation. Heartbeats provide disk identity and liveness. Querying an extent's current placement, adopting its content after a failed writer and reclaiming abandoned instances have independent completion conditions. [Internal Client operations](../../include/kyte/internal_chunk_client.h) · [Membership](../../include/kyte/chunkserver_membership.h)
