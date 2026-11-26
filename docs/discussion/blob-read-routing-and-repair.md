# Blob read routing and Chunk repair

**Status.** The six ordered changes are implemented. The [SDK contract](../publish/sdk.md), [MS contract](../publish/metaserver.md) and [routing measurements](../benchmarks/2026-11-25/blob-read-routing.md) describe the shipped behavior and its verification.

The readiness review reproduced an acknowledged append that could not check in after an unrelated repair, a stale read handle that could not use a repaired secondary, and a multi-stripe read that exhausted its deadline on a single stalled disk. In the routing experiment, 12,288 healthy reads went to the first of three replicas. An SDK prototype distributed them equally with the same RPC count. These results motivate the order below. [Readiness review](blob-io-readiness.md) · [Experiment](../benchmarks/2026-11-25/blob-replica-read-selection.md)

## Delivery order

| Step | Change | Acceptance gate |
|---|---|---|
| 1 | Separate read-map invalidation from writer validation in MS. Keep the read-map version advance when a repaired slot becomes eligible or its UID changes. Validate writer operations against the live session, writer epoch, active group and placement, sealed prefix, and pending recovery or mutation. Check the predecessor and candidate for group transitions. | With eight sealed bytes and a live successor, replace an old secondary. Append three bytes at offset eight, check in, read all eleven bytes through an independent reader and close successfully without lease recovery. A superseded writer, a delayed commit for the previous group and a request racing a tail truncate or freeze must still fail. |
| 2 | Share source eligibility and failure classification. Carry failures across the slices of one public read. Refresh a stale read map once inside the original deadline. Preserve the donor error that justifies refreshing. | Open a reader, replace a sealed secondary, then stop the primary. The same handle reads the range from the new instance. An unchanged map and insufficient sources produce a bounded error with zero valid bytes. Healthy reads within a cached range issue zero MS calls. |
| 3 | Rank equivalent replicas per SDK and prefer an existing eligible disk connection across handles. Single-flight the initial dial. Repair keeps its selected donor view for a transfer round. | Repeated reads on two handles of one client use one healthy connection. Independent instance seeds distribute first choices. |
| 4 | Apply the shared rules to EC degraded reads and sealed repair donors. Bound parallelism and temporary bytes. Use enough independent verified rows for each reconstruction, and retain the existing UAW tail proof. | With EC AW 4+2 and one stalled data disk, the 256 KiB fixture read completes with the original three-second budget. Test dynamic layouts, sufficient and insufficient sources, stale redo, and extra slow donors. The SDK and a sealed repair produce the same retained bytes from the same authority. A repair running alongside foreground reads stays within its background budget. |
| 5 | Distinguish control-plane group rotation from the submission of user bytes in Append. Track progress across the entire public call. Resolve an ambiguous activation using the same control operation identity before using the group. | Pause MS at an exact group boundary. If no payload was submitted, return the control failure and allow the same writer to resume after resolution while its lease is valid. If a prior portion of this call was accepted or a data reply was lost, preserve `OutcomeUnknown` and prevent blind replay. |
| 6 | Reconcile abandoned private units after an interrupted group creation. Start with the retired candidate and its planned targets. Once ownership is established, use the verified local UID for conditional deletion. | Kill the SDK between physical Create and group commit. A later writer can proceed, the abandoned units are eventually reclaimed, and a replacement instance at the same address or with the same logical Chunk ID survives. Missing ownership evidence leaves an actionable pending record. |

The SDK now overlaps known independent group ranges under its shared budget. A further placement change could spread **new** MS placements across independent eligible nodes so different groups can use more disks. Permanent-disk-loss writer takeover is a separate availability decision. The current closer requires fencing evidence for all participants. Progress without a returning disk needs an enforceable way to exclude its old writer or incarnation, including when the disk rejoins. If automatic takeover through permanent loss is a release requirement, this is a release gate. [Group placement](../../src/metaserver/groups.cc) · [Takeover](../../src/metaserver/lifecycle.cc)

For step 1, use the active `ChunkKey` already carried by tail progress and the predecessor or candidate carried by transitions. Validate the expected empty-active state explicitly. Check check-in, prepare, commit, sync and close in the same review. A successful repair in a different sealed group may change how readers reach it while the current writer can still prove its lease and append position. [Writer position and progress](../../include/kyte/meta/types.h) · [Repair publication](../../src/metaserver/replicas.cc)

## Ownership and sources

MS publishes the Blob's readable range, group layout, eligible slots and local UIDs. It supplies the seal decision, source revisions, target identity and authoritative Trim ranges for maintenance. The SDK locates each logical range using its cached read map. The target CS obtains its repair topology from MS and opens pinned, sealed donor views. Ordinary CS reads continue to serve local Chunk bytes and validate their CRCs. [Read map](../../include/kyte/meta/types.h) · [Repair authority](../../src/metaserver/replicas.cc) · [Local reads](../../src/chunkserver/local_chunk.cc)

Implement the common selection rules as small, transport-independent functions alongside the existing shared layout and codec code. Use borrowed views over `ReadSlice` and `RepairTopology`. Inputs include the requested range or target shard, layout, eligible slots, matching tail proof where applicable, and observations from this attempt. Outputs identify one direct source or independent equation rows. The SDK owns request deadlines, buffers and completion. The target CS owns donor-view lifetimes, bandwidth admission, readback and publication. Both paths already use `RsDecoder` and `UawTail`. [SDK reader](../../src/sdk/blob_reader.cc) · [Repair reader](../../src/client/repair_sources.cc) · [Decoder](../../include/kyte/protocol/rs_codec.h) · [Tail verification](../../include/kyte/protocol/uaw_tail.h)

| Requested bytes | Source selection |
|---|---|
| Replicated range | Choose one eligible copy covering the extent. A stable per-SDK ranking prefers warm disks. On failure, try the other eligible copies under the same deadline. |
| Complete EC stripe | The addressed data column serves the healthy read. A verified mirror of that same shard, if explicitly present in the topology, can supply it directly. Reconstruction requires D distinct independent formal rows from the same layout, stripe and byte columns. Two copies of the same row contribute one equation. |
| Partial EC UAW stripe | Attempt the addressed data unit inside the published extent. For reconstruction, combine eligible data rows with ordinal-specific redo from the same group, placement, writer epoch, version and redo window. Only the unwritten suffix specified by the proof can supply known zero padding. Verify the reconstructed logical tail digest. |
| Sealed page, suffix or whole-unit repair | MS must authorize the target and retained range. Pin and validate the donor instance, extent and seal decision. Apply authoritative discards and revalidate the target and decision before publication. A missing nonempty historical redo stream requires a verified copy of that same stream. EC repairs requiring unsupported discard translation remain pending. |

The public Blob and ordinary Chunk Read signatures stay as documented. An ordinary single-node Chunk read can address the current instance by Chunk ID. Every Blob source RPC binds the physical UID from the map, including direct reads, replicas, formal EC units and redo units. A donor view used to modify disk state always binds its physical instance. The healthy foreground path writes the selected range directly into the caller's buffer. [Chunk and Blob APIs](../publish/sdk.md) · [Repair publication](../publish/replica-repair.md)

The compact Blob mapping currently names one physical route per EC slot. Same-shard copying applies where a supplied topology explicitly lists another instance of that shard. For full-stripe decoding, dispatch a bounded set, add eligible spare rows on stalls or failures, and complete after D distinct verified equations arrive. A UAW tail also has to pass its digest. Successful foreground reconstruction serves the caller. The damaged local instance stays in its existing repair lifecycle.

```mermaid
sequenceDiagram
    participant R as Blob SDK
    participant M as MetaServer
    participant S as Source ChunkServers
    participant T as Repairing ChunkServer
    R->>S: Read one eligible range from the cached map
    alt Direct read validates
        S-->>R: Requested bytes
    else Source fails
        opt Stale source prevents progress
            R->>M: Refresh the read map within the deadline
            M-->>R: Published routes and visible bounds
        end
        R->>S: Read another copy or sufficient matching EC rows
        S-->>R: Inputs for verified completion
    end
    opt Sealed target scheduled for physical repair
        T->>M: Request target, donors, seal and Trim decision
        T->>S: Open pinned donors and fetch retained ranges
        T->>M: Recheck the decision before local journal publication
        T-->>M: Report verified installation evidence
    end
```

## Failure and completion

| Observation | Foreground action | Repair implication |
|---|---|---|
| Timeout or unreachable target | Remember the disk across this SDK’s handles for the configured cooldown, bound each source attempt and preserve time for alternatives. A busy target can yield to another eligible source within the remaining budget. | Retry with backoff under maintenance admission. Transient transport or load evidence alone does not establish persistent Chunk damage. |
| Local data-page CRC failure | Reject the failing bytes and try a valid source. Scope the observation to the physical instance and range. A BrokenReadOnly instance can still serve other ranges that pass local checks. | CS records confirmed local damage. Physical repair requires the authoritative sealed decision. A writable Chunk can await the client's seal-length decision. Treat an all-zero sealed interior page as ambiguous under best-effort Trim. A network checksum failure alone does not establish media damage. |
| Missing instance or a conflict on a UID-bound source read | Try an eligible current source. If stale placement prevents completion, reserve time for one MS refresh, then retry from the validated map. An address change for the same node and disk uses the existing endpoint resolver. | Reopen the pinned source after refreshing authority. A target decision change requires revalidation before publishing any bytes. |
| BrokenNotAvailable, short read inside a published extent, or conflicting evidence | Exclude the unusable source for the affected scope. Return verified bytes only on success. On final failure report zero valid bytes and preserve the actionable status or underlying cause. | Persist only locally established facts. When no source set validates, leave work pending and retain the damage record. |

Use a single refresh allowance across the public call, including an EOF refresh. Restart the affected reconstruction on one coherent snapshot after a map change. Re-evaluate retained bounds before returning bytes. A writer reading historical groups retains its locally acknowledged active tail when refreshing older routes. A connection failure on a disk and a stale UID on a single Chunk have different scopes and should not exclude one another's healthy sources.

Foreground work uses the original public deadline and the existing foreground admission path. Physical repair uses the maintainer, its separate admission and the existing configurable process bandwidth budget, default 128 MiB/s. Automatic jobs have bounded attempts per source set, bounded individual RPCs and subsequent maintenance rounds. They have no overall job deadline. An early EC completion must retain ownership of outstanding RPC buffers until their cancellation or completion. Late replies cannot write into caller memory after the public operation completes. [SDK executor](../../src/sdk/blob_executor.h) · [Repair options](../../include/kyte/chunkserver_options.h) · [Repair execution](../../src/chunkserver/chunk_repair.cc)

Use existing per-disk read counters to verify distribution. Record low-cardinality counts for direct reads, alternate reads, EC reconstructions, map refreshes and repair source-set changes. Compare foreground p50/p99, physical RPCs and bytes per public read, and repair bandwidth with repair idle and active. Slow or forced traces can carry group, slot and physical instance details. Keep those identifiers out of metric labels.

## Foreground PRead review, November 25

Read Open caches the published map. A read in the visible range uses a local binary search and contacts the selected CS. A call that starts inside cached EOF can return a short read at that boundary. The next nonempty read starting there can refresh the adopted length through MS. An ordinary healthy EC read uses the addressed data column. Alternate independent data or parity rows enter the path when reconstruction is needed. [Range lookup](../../src/common/blob_read_map.cc) · [Public contract](../publish/sdk.md#read-routing)

| Finding | Effect and follow-up |
|---|---|
| A mapped primary accepted an unbound Chunk read | Fixed by passing the map’s physical UID on every internal Blob Read. The cluster case recreates a sole replica at the same logical ID with eight different, CRC-valid bytes. The raw Chunk API can read them. The older Blob handle reports an error and zero valid bytes. |
| Repeated calls retried a stalled EC data column | Bounded per-source attempts and SDK-wide health hints apply to direct replica reads, formal decoding and UAW redo. The timed experiment exercises the default and an explicit 125 ms cap across two handles. |
| Concurrent public PReads share a handle FIFO | Adjacent ready async reads can share one I/O and callback order stays stable. Independent nonadjacent calls can still queue behind a slow callback. |
| A cached disk has one lane | All handles share a single dial and bound lane. Traffic to the same required physical disk can queue behind another operation. |
| A read spans several known groups | Bounded windows overlap independent groups using the existing unit pool. Packets within a group remain sequential. |
| A reconstructed UAW tail fails its digest | An additional eligible row unlocks every previously untried subset containing it. Implied zero rows stay fixed. Return verified bytes, an integrity error on exhaustion, or a deadline error when verification runs out of time. |
| Many handles or late donors retain resources | Per-SDK admission includes handles, maps, disk lanes, staging and EC workspaces. Closing a handle returns its reservation. A late donor owns its reservation until completion. |

[Read implementation](../../src/sdk/blob_io.cc) · [Handle scheduling](../../src/sdk/blob_handle.h) · [Per-disk RPC lanes](../../src/client/client_core.cc) · [Degraded batches](../../src/sdk/blob_read_batch.cc) · [Measurements](../benchmarks/2026-11-25/blob-read-routing.md)

## Verification and operating limits

The live cluster test opens an independent reader before replacing a sealed secondary, pauses the primary and checks the bytes through the original handle. It also pauses the control plane at a group boundary, exercises confirmed and uncertain Append progress, and kills a writer during private group creation. A second local Chunk at the same logical ID survives reclamation of its sibling. The MS service tests cover discovery followed by an MS restart before deletion. [Cluster tests](../../tests/ut/blob_cluster_test.cc) · [MS service tests](../../tests/ut/metaserver_service_test.cc)

A private Create carries an opaque creation tag. The responding disk supplies its own local UID. MS persists the verified UID before scheduling conditional deletion. A missing unit, a different tag or an unavailable target leaves discovery pending with backoff. Operators can inspect those attempts through the MS `inspect_creation` counter. [MS maintenance contract](../publish/metaserver.md)

The routing benchmark records per-disk read counts, latency for cold and warmed handles, and byte comparisons after a stalled data disk. The repair benchmark measures foreground reads on a target that is concurrently copying and verifying a sealed unit. [Measurements](../benchmarks/2026-11-25/blob-read-routing.md)

On November 25 the Clang/libc++ build passed all 66 unified tests, including the 14-CS live fixture, mock and MySQL MS transactions, metrics and binary module boundaries. Two MS chaos runs each executed 128 trials with mocked dependencies. Seeds `251125` and `251126` used configured fault probabilities of 50,000 and 75,000 parts per million, respectively. Each run hit all 12 injection sites. Together the runs re-created MS service instances 7,862 times and verified 9,901,821 bytes against the data oracle. [Chaos driver](../../tests/chaos/metaserver_chaos.cc)

Prometheus 2.42 also scraped snapshots obtained from the SDK C API and a running MS process through a test HTTP endpoint serving `application/openmetrics-text`. At the time the queries returned all seven SDK series and all eighteen MS operation/outcome combinations. The SDK API and MS diagnostic command are the production entry points for these snapshots. [SDK diagnostics](../publish/sdk.md) · [MS diagnostics](../publish/metaserver.md)
