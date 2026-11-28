# MetaServer authority over Chunk Groups

Design proposal for clustered operation, based on the November 25, 2026 code audit. The agreed boundary gives MetaServer (MS) authority over placement, writer leases, publication, isolation, repair and destruction. The SDK creates the physical units on the ChunkServers (CS) chosen by MS and issues Append and PRead directly. A *slot* is one copy, data shard, parity shard, or redo unit in a group. A *binding* identifies the physical instance assigned to that slot. Losing one binding can leave the group readable. [Current MS contract](../publish/metaserver.md) · [Blob stack audit](blob-stack-audit.md)

The current implementation persists per-slot isolation, uses an indexed inspection task, and relocates reconstructible sealed units. The reader policy was agreed on November 26, 2026. Degraded writer takeover remains an open decision.

| Boundary | Contract or proposal | Consequence |
|---|---|---|
| A previously opened reader still has a direct route to an isolated disk | Keep the cached view. After the cached copies and decoding alternatives fail, PRead can refresh once and use a replacement within its original deadline. | Healthy reads stay on CS. A durable Freeze already rejects later Appends on that instance. |
| An expired writer has an unreachable participant | Require a fence that prevents the old writer from acknowledging new data and prove a readable EOF covering all previous successful Appends. Use the layout's acknowledgement rules, frozen extents and UAW version/digest. Keep the operation pending while the evidence leaves acknowledged bytes unaccounted for. Allocate a fresh group for the next writer after the decision. | A degraded takeover needs a durable acknowledgement witness or an equivalent proof. Check-in alone is a lower bound. |

[Implemented isolation and repair contract](../publish/metaserver.md)

### Verification of the implemented path

The MS service tests use two service instances and a controlled store clock. They cover duplicate hints, a healthy disk returning before the grace period, loss of an authorized staging object, a full spare, a concurrent trim and UID reuse during cleanup. The real-process Blob test pauses a bound CS before writer close, verifies the bytes directly on the newly installed CS and through a fresh SDK handle, then resumes the old CS and checks its conditional deletion. It exercises three replicas, EC AW 2+1, and EC UAW 2+1 with a partial final stripe. [MS isolation tests](../../tests/ut/metaserver_service_test.cc) · [Real-process scenarios](../../tests/ut/blob_cluster_test.cc) · [MySQL group fetch measurements](../benchmarks/metaserver.md#metaserver-group-fetch)

## Baseline at the start of the audit

| Path | Behavior at audit time | Change proposed |
|---|---|---|
| Create, open and rotate | Create reserves the Blob ID and name. OpenWrite places a private candidate. The SDK calls CreateUnit on each target, collects UIDs, and submits CommitChunk. Rotation repeats this sequence. A read open fetches a committed map from MS. | Keep delegated physical creation. Bind each Create to the authorized target and parameters, make a retry recover its receipt, and let MS verify the evidence before publishing. [SDK installation](../../src/sdk/blob_io.cc) · [MS allocation and commit](../../src/metaserver/groups.cc) |
| Routine I/O and close | The SDK appends to the active plan, performs read fallback and EC decoding, and checks in progress. Writer close calls MS. Reader close releases local resources. Several public range and barrier operations still return Unsupported. | Keep the direct I/O path. Send both kinds of close to MS under the proposed contract. Complete range changes and durability barriers against the authoritative writer/group state. [SDK I/O](../../src/sdk/blob_io.cc) · [SDK entry points](../../src/sdk/blob_client.cc) |
| Error reports | The in-process ReportReplicaState checks the RS disk session, report sequence, placement and UID. It can schedule repair from an observation. The network exposes disk heartbeat, repair topology and installation watch. The batch report has no corresponding production wire operation. | Add SDK check requests, CS evidence reports and an MS verification decision. A successful report acknowledgement means MS accepted the evidence for processing. [Maintenance contract](../../include/kyte/meta/maintenance.h) · [Report handling](../../src/metaserver/replicas.cc) · [MS wire](../../include/kyte/protocol/meta_io.h) |
| Quarantine and repair | CS can quarantine a healthy sealed instance using the topology revision and local journal sequence. Its scrubber can start repair directly, including when configured with the network topology client. MS can schedule repair for an observed damaged sealed slot at its existing target. | Give MS explicit per-binding routing and replacement authority. Keep local detection, protective rejection, staging and I/O in CS. In clustered operation, distributed repair runs under an MS decision. Standalone diagnostics retain their single-disk scope. [CS quarantine and repair](../../src/chunkserver/chunk_repair.cc) · [CS scrubber](../../src/chunkserver/chunk_scrubber.cc) · [Cluster wiring](../../src/service/chunkserver_host.cc) |
| Maintenance and reclamation | The logical scheduler expires sessions and reclaims prefixes. A separate physical worker claims indexed work and runs CS RPCs outside transactions. The production adapter issues Freeze, Seal and conditional Delete, and can inspect a Create tag. Its repair branch polls GetChunkInfo for an installation. Remote inventory, active-tail inspection and physical trim still have gaps. | Reuse the scheduler and claim protocol. Dispatch an MS-authorized repair through the existing CS repair client, then verify its installation. Add timed rechecks, relocation and rejoin reconciliation. Project authoritative logical trim ranges onto EC units before the dependent repair or discard. [Scheduler](../../src/metaserver/metaserver.cc) · [Work execution](../../src/metaserver/maintenance.cc) · [CS adapter](../../src/metaserver/chunk_control.cc) · [CS repair client](../../include/kyte/internal_chunk_client.h) · [Trim projection](../../src/client/meta_repair_topology.cc) |

MS now combines the stored EOF coverage with observations of the bound instances when publishing read routes. The full map, sealed range pages and repair views use the same slot mask. Repair donors also require a durable seal, a bound UID and a different slot from the target. A healthy observation preserves any coverage exclusion established at takeover. MS records changes to the published mask, map version, sealed source revision and resulting work in one transaction. The SDK refreshes an exhausted cached route on demand. [Eligibility policy](../../src/metaserver/replica_health.cc) · [Replica transactions](../../src/metaserver/replicas.cc) · [Read-map construction](../../src/metaserver/read_map.cc)

## Internal modules

Use the existing MS process, RPC listener and metastore. Keep the service façade responsible for dispatch, transaction scope, namespace and operation replay. Each business area owns the transitions of its records. A transition spanning a Blob and a group takes the same transaction in both modules. The file names below identify starting points for the refactor.

| Module | Starting point | Responsibility |
|---|---|---|
| Blob catalog and read views | [catalog.cc](../../src/metaserver/catalog.cc), [read_map.cc](../../src/metaserver/read_map.cc) | Own names, retention boundaries and the Blob-to-group index. Serve Stat, OpenRead and range refresh from committed mappings. Use one eligibility projection for full maps, range views and writer reads. |
| Writer sessions and lease closer | [service.cc](../../src/metaserver/service.cc), [lifecycle.cc](../../src/metaserver/lifecycle.cc), [lease_closer.cc](../../src/metaserver/lease_closer.cc) | Own the exclusive writer, session expiry, Sync, Close and the adopted EOF. Coordinate Truncate and FTruncate with Blob retention. Keep the layout-specific tail decision independently testable with supplied fence evidence. |
| Chunk Group lifecycle | [groups.cc](../../src/metaserver/groups.cc), [lifecycle.cc](../../src/metaserver/lifecycle.cc) | Own Prepared, Active, Sealed and Retired, physical slot bindings, predecessor checks and conditional retirement. Publish the new group together with the predecessor boundary. Only this module can install a new binding for a slot. |
| Replica health and repair decisions | [replicas.cc](../../src/metaserver/replicas.cc), [replica_health.cc](../../src/metaserver/replica_health.cc) | Resolve the observed instance, decide whether to probe, isolate, readmit or replace it, select the repair scope and emit durable work. Keep storage, network calls and wall-clock reads outside the policy. |
| Placement | [placement.cc](../../src/metaserver/placement.cc), [placement_directory.cc](../../src/metaserver/placement_directory.cc) | RS supplies disk identity, session and endpoint. The directory caches candidates and the policy selects distinct eligible nodes. For replacement, exclude the failed target and nodes already hosting retained siblings. |
| Maintenance scheduling and execution | [metaserver.cc](../../src/metaserver/metaserver.cc), [maintenance.cc](../../src/metaserver/maintenance.cc), [chunk_control.cc](../../src/metaserver/chunk_control.cc) | The scheduler finds due work. The worker claims it, calls CS and delivers evidence back to the owning module. Continue using the membership loop, the logical scheduler and the physical worker. Use a bounded due batch and per-disk budgets for probes and repairs. |

Keep shared request and receipt types with the existing [client contracts](../../include/kyte/meta/client.h) and [maintenance contracts](../../include/kyte/meta/maintenance.h), and durable records and indexes in the [MS store model](../../include/kyte/meta/store.h). Centralize grace and retry settings in the MS options. The implemented replica-health policy derives read eligibility and repair scope from the group and its observations. The service persists the decision and any resulting work using the existing Work and Ready records. A future isolation grace period can use metastore time in this same transaction.

## Ownership and API boundaries

These are logical interfaces in the existing MS process. Method names below describe the proposed contract. Existing types and methods should be extended where they already express it.

| Caller and interface | Operations | Result and authority |
|---|---|---|
| SDK → MS, Blob metadata | Create, lookup and names, Stat, OpenRead / refresh, OpenWrite, PrepareChunk, CommitChunk, check-in / renew, Sync, CloseRead / CloseWriter, Truncate, FTruncate, Delete | Preserve the existing group protocol. OpenWrite or PrepareChunk can issue a private candidate to the current writer. CommitChunk adopts the predecessor boundary and publishes the successor. Close applies to this handle. A subsequent write open can append to the same Blob ID. |
| SDK → MS, anomaly hint | RequestChunkCheck with Blob/group/slot if known, observed map version, target, operation, status and optional offset/range | MS returns the current map version and either a verified finding or acknowledgement of a queued check. The SDK can cool down a route and read an alternative immediately. A stale-route rejection or exhaustion of sources triggers a map refresh within the request deadline. A request to settle an old writer goes through MS writer recovery, which validates ownership and lease state before issuing Freeze. |
| SDK → CS, delegated creation and Blob data | CreateUnit on an issued candidate, Append and PRead on a published plan | CS checks the Create authorization locally and returns a verifiable receipt. Keep existing offset and instance checks for writes, CRC validation and SDK-side encoding/decoding. Healthy in-group I/O uses the cached route. |
| CS → MS, observations | Heartbeat and rejoin reconciliation, ReportReplicaState for damage or command failures, acknowledgement of applied serving-policy revisions | Include disk session, report sequence, local Chunk ID, known UID, journal sequence, error and known page range. Correlate a freeze or install with its decision ID. MS maps the physical identity to a group. MS itself records a timed-out command even when CS cannot send a report. |
| MS → CS, inspection and lifecycle | InspectCreation, inspect a unit or CRC range, paged inventory, apply or release isolation, Freeze, Seal, Repair / InstallReplica, Discard and Delete | MS supplies the expected target and revision. CS validates preconditions, executes locally and returns physical evidence. Repair can create a replacement at MS direction. Its data flows directly between CS instances. An operator's online lifecycle request enters through MS under the same rules. |

Keep physical creation inside the Blob SDK implementation. Enforce the SDK data and delegated Create permissions and the MS control permissions at the CS receiver. Local startup recovery, CRC checks, immediate rejection of corrupt data and reclamation authorized by a durable delete remain CS responsibilities. [Current CS dispatcher](../../src/transport/photon_chunk_server.cc) · [Internal Chunk client](../../include/kyte/internal_chunk_client.h)

## Opening a writer and changing groups

```mermaid
sequenceDiagram
    participant SDK
    participant MS
    participant DB as Metastore
    participant CS as Selected ChunkServers
    SDK->>MS: OpenWrite or PrepareChunk
    MS->>DB: Record mutation, epoch, ordered candidate and creation tag
    MS-->>SDK: Private candidate and target-scoped Create permissions
    SDK->>CS: CreateUnit on assigned disks in parallel
    CS-->>SDK: Bound Create receipts and local UIDs
    SDK->>MS: CommitChunk with receipts and predecessor progress
    MS->>DB: Verify epoch and predecessor, bind UIDs and publish atomically
    MS-->>SDK: Ready plan and append offset
    SDK->>CS: Append directly using the ready plan
```

Bind each Create authorization to the candidate, writer epoch, target disk, unit ID, requested parameters and validity period. Today the creation tag identifies a local entity for inspection, and the ordinary commit checks a vector of nonzero UIDs. The proposed CS receipt binds its target and local UID to that exact authorization so MS can verify it at Commit. A retry with the same authorization and matching parameters recovers the original receipt. A different binding conflicts. On an ambiguous result inspect the original candidate before adoption or cleanup. MS validates epoch and predecessor, and retires abandoned candidates. Keep retirement evidence long enough to exclude any late Create still permitted or in flight. [Local Create and inspection](../../src/chunkserver/local_chunk.cc) · [Candidate commit](../../src/metaserver/groups.cc)

The SDK may later prepare one successor while it writes the active group. Finish activation at the confirmed predecessor boundary. Keep candidate creation separate from user write admission. CS can check a write authorization issued on activation when admitting the writer for that unit, including after reconnect. Ordinary reads and writes use the cached route. If the SDK disappears, another MS can recover a commit receipt or retire the candidate with the existing conditional cleanup mechanism.

Use one stable mutation ID across retries and MS failover. An accepted pending open keeps the writer session and operation identity until completion, cancellation or expiry. The internal client may poll or replay the same operation. The public caller gets the existing Status semantics, including an unknown outcome when a submitted change cannot be resolved within its deadline. [Existing operation receipts](../../src/metaserver/service.cc) · [Private candidate cleanup](../../src/metaserver/lifecycle.cc)

## Reporting an unreachable or damaged unit

Add one internal Blob SDK-to-MS operation, `RequestChunkCheck`. The public Blob API keeps its existing signatures. Extend the existing CS report and inspection contracts. Keep `ClaimWork` and `ReportWork` internal to MS. SDKs keep their direct read fallback and per-endpoint cooldown. An uncertain Append retains its outcome while MS investigates. Reporting an incident gives no permission to replay that write.

| Interface | Request and response | Handling |
|---|---|---|
| SDK → MS, `RequestChunkCheck` (new) | Send Blob ID, group ID, slot, physical target and unit ID, known UID, observed map version, failed operation and status. Optionally include the affected range and its address space. Return Status, current map version and a disposition such as Queued, Verified or RefreshMap. | Resolve the observed binding from the committed map. Coalesce matching checks by binding and failure category with bounded ranges. Return Queued after the work is durable. Repeating a hint joins the same check. If the instance has changed, return RefreshMap. Readers can report from their compact maps without fetching a placement revision. [Cached reader fields](../../include/kyte/meta/types.h) |
| CS → MS, `ReportReplicaState` (wire the existing service method) | Send disk session, report sequence and a bounded batch of local unit IDs, UIDs, phases, journal sequence and damage or command evidence. Include a page range when known, or a decision ID and freeze token for a failed command. Return the durably accepted sequence. | CS reports physical facts. MS resolves group, slot and current placement using its index and the disk identity. Verify supplied revisions when available. An identical replay keeps the same acknowledgement. A conflicting payload for the same sequence fails. For incremental reports, a gap requests retransmission or paged inventory. A superseded physical observation cannot overwrite current state or keep unrelated valid entries from advancing. [Existing report](../../src/metaserver/replicas.cc) · [Disk and work contracts](../../include/kyte/meta/maintenance.h) |
| MS → CS, targeted inspection | Reuse GetInfo or InspectCreation for the bound instance. Add bounded range verification for suspected media damage and implement the generation-bound paged inventory adapter for disk rejoin. Return observed UID, journal sequence, phase, verified range and typed result. | Resolve timeouts with bounded attempts and backoff. A NotFound response from the expected disk, a CRC failure on a particular page and failure to reach the disk provide different evidence. A Freeze with an unknown outcome is retried with its original decision identity. [CS adapter](../../src/metaserver/chunk_control.cc) |
| MS → CS, repair and retirement | Dispatch the existing internal Repair or InstallReplica operation with the MS decision revision and target binding. The target obtains the authorized topology, trim ranges and source revisions. Return the installed identity and seal evidence. For cleanup pass the retired target and expected UID to Delete. | Accept a staging target on a spare only under the matching pending decision. Compare binding and revisions before publishing. Retain the old binding for cleanup, including when its disk returns after the slot moved. The current worker validates jobs against the group's current slot, so retirement jobs need to reference the persisted old binding explicitly. [Task validation](../../src/metaserver/maintenance.cc) · [CS repair operations](../../include/kyte/internal_chunk_client.h) |

```mermaid
sequenceDiagram
    participant SDK
    participant MS
    participant DB as Metastore
    participant W as MS worker
    participant CS as Target CS
    SDK->>MS: RequestChunkCheck for the observed slot and UID
    MS->>DB: Match current binding and insert or reuse due verification
    MS-->>SDK: Queued and current map version
    W->>DB: Claim verification work
    W->>CS: Inspect the named instance or verify the affected range
    alt Binding changed while the probe ran
        W->>DB: Discard superseded evidence
    else Current instance is healthy
        W->>DB: Complete check without changing the route
    else Current instance meets isolation policy
        W->>DB: Commit exclusion, routing versions and due recheck together
    end
```

Use the same policy for CS reports, an MS command timeout and periodic disk reconciliation. Share a disk-session reachability probe across waiting checks and use backoff for repeat probes. Follow up on affected bindings in bounded batches. Maintain the reverse index from disk to bindings in the same transaction that changes each binding. The maintainer can then reconcile a lost disk even when every SDK is idle. Require a fresh RS view and target-specific evidence before widening the scope of an incident. Back off when the control plane itself is unavailable. Monitor report admission and the age of outstanding checks.

## Isolating a binding and handling its return

Keep the group lifecycle (Prepared, Active, Sealed, Retired), the CS's physical health, and the MS decision about one binding as separate facts. A network incident may withdraw an otherwise healthy slot. Lifting that exclusion must preserve any local media damage and any prior writer fence. Persist the current binding and its revision, isolation reason and time, next check, and evidence of enforcement. A replacement has its own binding identity. The repair job can record its progress in the existing work queue. A disk-to-binding index supports bounded reconciliation when a disk with many units disappears. [Current records and indexes](../../include/kyte/meta/store.h)

| Event | MS decision | Serving and repair behavior |
|---|---|---|
| SDK sees a timeout, offset mismatch, or CRC error | Coalesce hints for the observed binding. Check RS session, resolve and probe the target. For a CRC report, request range-specific evidence. A healthy metadata lookup alone cannot validate a data page. | SDK can use another eligible source. A healthy authoritative check closes the incident. A stale hint cannot change the successor's state. |
| CS detects a CRC failure or reports a freeze error | CS protects local I/O immediately. MS checks instance, session, revisions and supplied evidence, then probes or replays the particular command as needed. | Record a known bad page separately from an unreachable instance. A timeout after Freeze submission leaves its outcome unknown. Recover the receipt with the same freeze token. |
| MS verifies that a binding should be isolated | Persist **Quarantined**, withdraw the slot from new read maps and repair-source plans, and advance the affected versions. Start the grace period at the first MS-verified unavailability. | Publish routes to surviving verified data. Track physical enforcement separately. Repeated hints, worker retries and MS restarts preserve the original grace deadline. |
| The disk returns during the grace period | Reconcile its RS session, binding, UID, local journal position, phase and relevant content or frozen-tail evidence. Only a current MS decision can release isolation. | Re-admit an unchanged verified instance when appropriate. A once-frozen writer incarnation stays fenced. A stale response loses to a newer decision. |
| The grace period expires and the instance is still unavailable | The maintainer rechecks evidence and the current revision, then records **Missing** for the old binding and schedules replacement when the group is sealed and sources suffice. Missing records a service decision even if the old bytes still exist. | Use another eligible disk under the placement policy. A late return stays isolated. The expiry schedules repair work and grants no authority to discard data or choose an EOF. |
| Replacement is verified and installed | Atomically publish the new binding and eligible sources, bump map and placement revisions, and retain retirement evidence for the old binding. | Only the published binding serves the slot. A returning old UID is conditionally cleaned up. The other current units on that disk may serve after disk reconciliation. |

Use a configurable `repair_grace_period` for unreachability. The duration is an operator policy. Persist the due time using metastore time. A positive, verified defect on a sealed page can proceed to page repair under its own policy. For a whole missing slot, repair reconstructs onto a spare. Its installation must verify the seal, placement, source and authoritative trim revisions, target UID or creation tag, logical length and integrity. If the Blob was deleted, truncated, or re-placed during staging, re-evaluate before publication. Keep retirement evidence until an old instance can be identified and reconciled, including after a lost delete reply. [Current CS repair primitives](../../include/kyte/internal_chunk_client.h) · [Current repair decisions](../../src/metaserver/replicas.cc)

Apply each physical command conditionally at the CS as well as when MS adopts its result. Bind the command to the physical identity and decision revision. A replay of the same command returns the recorded effect. A conflicting or superseded command is rejected before touching the current instance. For long repairs, extend the existing Repair operation to accept or resume that decision on the target's maintainer and acknowledge admission promptly. The MS physical worker can then service Freeze and verification while the CS transfers bytes. Match the installation receipt to the decision before publishing. Worker claim turnover can resume the same decision. Use deadlines and backoff per attempt, and keep unfinished decisions durable until completed or superseded.

### A map change and a physical fence take effect at different times

The current CS serving check uses the RS lease. An SDK may keep both a map and an established CS connection. A disk can lose connectivity to MS while still answering that SDK. Removing an entry from a newly published map alone cannot stop such requests. [Membership check](../../include/kyte/chunkserver_membership.h) · [Cached read selection](../../src/sdk/blob_reader.cc)

The chosen read policy allows an existing handle to continue serving its view. PRead refreshes on demand, including after a complete set of cached alternatives fails. A frozen unit retains its readable extent and rejects Append. The Lease Closer still requires all freeze receipts. A future guarantee of bounded revocation across network partitions would require a separate contract, including how long a healthy disk can serve during a control-plane outage. [PRead contract](../publish/sdk.md) · [Local Freeze](../../src/chunkserver/local_chunk.cc)

### Sealed reads and active-writer takeover

A sealed group already has an authoritative length. Serve a range from an eligible intact copy or enough matching EC units to reconstruct it. UAW tail reads also require data consistent with the authoritative version and digest. Start serving recoverable ranges as soon as suitable sources are known, independently of the repair deadline.

For an active group, SDK acknowledgements can lead MS check-in. Check-in supplies a lower bound. The existing Lease Closer must account for every possible acknowledged prefix and exclude the old writer before opening a new group at the adopted EOF. Implement the decision as a pure function over layout, writer/recovery epoch, confirmed lower bound, frozen or retired slot evidence, and UAW redo versions, boundaries and digests. Its outputs are a provable EOF with readable slots, or Pending with the missing evidence. Keep layout-specific proof rules explicitly tested for replication, EC AW whole stripes and EC UAW formal stripes plus tail. An RS expiry, an SDK-reported EOF or a count of responsive nodes alone cannot supply the proof. With sufficient evidence and enough distinct placement nodes, a writer can move to a fresh group before the repair grace period expires. [Current all-slot fence](../../src/metaserver/lifecycle.cc) · [UAW recovery](../../src/metaserver/lease_closer.cc)

### Next investigation for a permanently missing writer participant

Start with three replicas. The SDK acknowledges a write step after validating all three physical Append receipts and rechecking the writer lease. The current MS waits for every Freeze receipt before comparing lengths or digests. A first candidate rule can examine two healthy, durably Frozen survivors with matching length and suffix digest at or above the last check-in. The adopted EOF must include every byte for which the SDK returned success. A prefix from an Append that returned OutcomeUnknown may also survive under the existing API contract. Equal on-disk lengths cannot reveal whether the client received an ACK. Compare the suffix bytes through their digests, verify that the adopted extent remains readable, and show that a delayed write on the retired binding cannot contribute to a later successful Append on the old group. A replacement writer would receive a fresh group. Ambiguous evidence keeps the decision pending. [Writer acknowledgement](../../src/sdk/blob_io.cc) · [Current takeover gate](../../src/metaserver/lifecycle.cc)

Exercise the point after SDK success and before Checkin, an incomplete Append, a missing first slot, return of the retired disk and an MS restart during the decision. Compare bytes against an independent log of acknowledged writes. EC AW requires a separate proof for complete decodable stripes. For EC UAW, a partial write touches its data units and redo units, while a completed stripe writes its remaining data and formal parity. Tail version, digest and coverage matter alongside the number of frozen units. [Stripe encoding](../../src/sdk/stripe_encoder.cc) · [Current UAW recovery](../../src/metaserver/lease_closer.cc)

## Refactor order and acceptance

| Stage | Deliverable | Acceptance gate |
|---|---|---|
| 1. Boundaries and delegated creation | Keep the current service entry points. Separate replica decisions from queue execution, verify delegated Create permissions and receipts, and centralize eligibility projection. | Current placement, writer and map tests pass. Lose a Create or Commit reply and retry through another MS. The same candidate returns the same UID. A different or revoked candidate cannot activate it. Cleanup still finishes after the SDK exits. |
| 2. End-to-end verification and isolation | Wire RequestChunkCheck and ReportReplicaState, implement targeted inspection, persist per-binding exclusion and grace, and refresh exhausted SDK routes. | A healthy target with an SDK-only disconnection stays eligible. Repeated hints coalesce. A verified isolation updates the next read map and repair topology atomically. Test stale sessions and UIDs, two racing MS instances, and an old SDK connection across rejoin. |
| 3. Degraded takeover | Extend the current Lease Closer and independently test its decision for each layout and missing role. | Kill the writer after an ACK and before check-in. Keep a participant offline. A successor appends at the correct EOF when evidence suffices, or sees Pending. Deliver a delayed old request and restart MS. An independent reader verifies all acknowledged bytes. |
| 4. Repair and destruction | Implement paged disk reconciliation, MS-directed local repair, relocation, EC trim projection and conditional cleanup of the retired instance. | Exercise disk return on either side of the grace deadline. Crash during staging, local install, MS publication and cleanup. Race repair with Truncate/Delete and local ID reuse. Fresh maps select the published binding, and cleanup reclaims only its retired predecessor. |

Run policy tests with explicit evidence and time, MS contract tests with mock RS/CS and an injected store, then multi-process chaos with real service boundaries. Run bounded, indexed work outside foreground transactions and preserve disk repair bandwidth limits. Track oldest unverified hint, unenforced isolation and pending takeover, due repair backlog and stale-command rejections. Put group ID, slot, node, disk, UID and decision revision in decision logs and traces. Use bounded labels for aggregate metrics.
