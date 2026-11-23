# Chunk creation and reconciliation

This is a control-plane design proposal. The standalone ChunkServer currently creates an instance under a caller-supplied Chunk ID. It can describe an existing instance and install a sealed missing replica. MetaServer currently implements its service lifecycle. [Local creation](../../src/chunkserver/local_chunk.cc) · [Replica descriptor](../../include/kytestore/client/types.h) · [MetaServer](../../src/metaserver/metaserver.cc)

## Proposed order

| Step | Owner | Durable fact and visibility |
|---|---|---|
| Reserve | MetaServer | Allocate a cluster-unique logical Chunk ID and persist a pending placement with its Blob position, storage profile, shard assignments and target node/disk IDs. Associate a Blob allocation request with this record so a retry retrieves the same decision. Ordinary Blob lookups still see the previously committed mapping. |
| Create replicas | Internal client acting on the placement | Resolve endpoints through RootServer and send Create to the selected disks in parallel. Each CS creates its local physical instance and persists its Create transition. Record or query the local UID and actual profile on each bound disk. Every replica has its own UID. |
| Publish | MetaServer | Once the creation policy is met, atomically change the pending placement to active and attach it to the Blob at the reserved position. Fence this change on the still-current pending decision and Blob version. Only then return a usable placement to the Blob writer. |

For a first implementation, require all selected targets to confirm creation. That means three replicas for `Replica3` or all nine shard placements for `Ec6_3`. Degraded creation would need an explicit write-ack policy, a durable list of missing members and a path to fill them. The threshold for reconstructing sealed data does not establish the write policy for a new Blob.

Persisting the intent first lets a new coordinator find the assigned disks if its predecessor fails mid-create. Waiting for physical confirmation before publishing keeps an incomplete placement out of the Blob address space. The MS transaction covers reservation or publication only. Network IO happens between those transactions. Ordinary appends to the active Chunk can use its cached placement.

## Reconciling an interrupted create

| Observation | Proposed action |
|---|---|
| MetaServer has a pending placement and a disk reports `NotFound` | Retry Create on the assigned disk while the decision is current. Resume an interrupted coordinator from the pending record. |
| Create timed out or returned `AlreadyExists` | Fetch the internal replica descriptor on the bound node and disk. Check the Chunk ID addressed by the request, profile, shard index, capacity and expected initial state. If a UID was already recorded it must match. For a previously unknown UID, adoption of an empty, healthy, unsealed instance relies on the MS guarantee that this logical ID was issued exactly once. A conflicting observation stays pending for reconciliation. |
| All disks created their instances but the publish response was lost | Look up the original allocation. Return an already active mapping, or finish its conditional publication if it is still pending. |
| Placement was abandoned or replaced and an old Create completes late | Recheck the authoritative placement. Retire confirmed extra instances by their local UIDs. Retain the abandoned decision long enough to reconcile late effects and never reissue its logical ID. A timeout or one missing report is insufficient evidence to delete anything. |

Discovering a missing replica of a known Chunk requires a targeted descriptor query. Discovering an unexpected Chunk on a disk also requires a bounded, paginated disk inventory. Heartbeats convey liveness and disk identity. The current CS supports known-ID queries, whereas enumeration and the MS state machine are future work. [Internal Client operations](../../include/kyte/internal_chunk_client.h) · [Membership](../../include/kyte/chunkserver_membership.h)
