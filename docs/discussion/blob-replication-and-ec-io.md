# One Blob I/O path for replication, EC AW and EC UAW

The discussion below records the design and its original starting point. The implemented Create, Append and PRead contracts for Replica3, EC AW and EC UAW are published in the SDK and MetaServer guides. [Blob SDK](../publish/sdk.md#redundancy-at-blob-creation) · [MetaServer](../publish/metaserver.md)

## User contract

The Blob mode and geometry are fixed at creation. Open by ID retrieves them from MS. Synchronous and asynchronous calls use the same handle, offset, completion and error rules. Replica3 remains the default. Replica1 can use the same replication path with one target.

| Property | Replica3 | EC AW | EC UAW |
|---|---|---|---|
| Units per group | 3 replicas | `k` data and `m` parity | The same formal units plus `m` redo |
| Nonempty Append | Any byte length | Current Blob EOF and request length must both be multiples of the logical stripe size | Any byte length |
| Required write replies | All 3 replicas | All `k+m` formal units for the stripes being appended | Affected data plus all parity units when completing a stripe, or affected data plus all redo units for a partial stripe |
| Healthy PRead | One eligible replica | Addressed data unit | Addressed data unit |
| Unavailable or corrupt data unit | Try an eligible alternative covering the adopted bytes | Decode the requested byte columns from `k` distinct eligible formal units in the same stripe | Same decoder for the complete prefix. For the partial tail, use data and redo consistent with the selected tail version. |

For 8+3 with 64 KiB packets, the stripe size is 512 KiB. An EC AW Append of 512 KiB at zero advances each of 11 local streams by 64 KiB. An Append of 4 KiB returns `InvalidArgument` before any data or group-rotation RPC, leaves EOF unchanged and allows a subsequent aligned Append. A PRead of 97 bytes at offset 17 is valid for every mode. Zero-length Append retains its existing no-op semantics on a valid writable handle. The caller's capacity remains the upper bound. With EC AW, a remainder smaller than a stripe cannot accommodate another nonempty append. Group boundaries, recovery and any control operation changing the AW writer EOF must preserve stripe alignment.

## Where the code belongs

| Owner | Proposed responsibility |
|---|---|
| Shared layout code | Represent the existing mode, `EcLayout` and layout version as one immutable value used by MS and SDK. Own slot count/order, logical-to-unit offsets, group sizing and expected unit extents. Reuse `ChunkPlan`, `ReplicaSlot`, read-map blocks and their codecs. Describe slots collectively as units. Validate the actual slot count for each mode. |
| SDK | Keep one `BlobIo` for read and write handles. Plan each append into a bounded set of unit slices with local offsets and borrowed buffers. Use one submission, receipt-validation and failure path. Share the parameterized systematic Reed–Solomon codec between AW and UAW. Only UAW allocates tail state, emits redo or parses redo on a degraded read. |
| MS | Own the Blob mode, mapping, placement revision, writer epoch, adopted EOF and eligible read sources. Use one candidate activation transaction and typed per-unit progress. Only UAW requires tail version, digest, parity prefix and valid redo windows. |
| CS | Store one local Chunk byte stream. Own local identity, CRC, capacity, expected Chunk offset, Freeze, Seal, lifecycle journaling and local repair installation. All foreground I/O uses the existing ChunkFS/SPDK path. |

The plan extends the existing types directly. A layout calculates which bytes a unit needs. The common transport handles node and disk binding, deadlines, parallel submission and receipt validation. The normal data spans can point into the caller's buffer. Encoding allocates its outputs and the healthy reader writes into the caller's buffer. [Blob I/O](../../src/sdk/blob_io.cc) · [Group and progress types](../../include/kyte/meta/types.h) · [Read routing](../../src/common/blob_read_map.cc) · [GF arithmetic](../../include/kyte/protocol/rs_field.h)

## Create and activate a group

CreateBlob keeps the existing single MS transaction for the name, ID, capacity, layout and operation decision. It sends no disk RPC. Write Open can return the first private candidate in its existing response. Later rotations use Prepare for the successor.

```mermaid
sequenceDiagram
    participant App
    participant SDK
    participant MS
    participant CS as Selected ChunkServers
    App->>SDK: CreateBlob with name, capacity and layout
    SDK->>MS: Commit empty Blob
    MS-->>SDK: BlobId
    SDK-->>App: BlobId
    App->>SDK: Open for Append
    SDK->>MS: OpenWrite
    MS-->>SDK: Writer epoch and prepared group
    SDK->>CS: Concurrent CreateChunk on each planned target
    CS-->>SDK: Local instance UIDs
    SDK->>MS: Commit group with bound targets and predecessor
    MS-->>SDK: Active mapping and append offset
    SDK-->>App: Writable handle
    App->>SDK: Append bytes
    SDK->>CS: Append unit slices at expected local offsets
    alt All required receipts match
        CS-->>SDK: Confirmed local offsets and lengths
        SDK-->>App: Actual Blob offset and length
    else A required reply is lost after submission
        SDK-->>App: OutcomeUnknown
    end
```

Generalize `PrepareChunk` and `CommitChunk` so every mode binds its Create receipts before the first data write. A Commit checks writer ownership, predecessor and placement revision, seals the predecessor's adopted extent and activates the successor atomically on rotation. Keep the current UAW behavior of leaving a protected tail in its predecessor. Commit retries reuse the operation identity. A missing Create reply leaves a private candidate that can expire. `AlreadyExists` and an empty Chunk cannot establish ownership. Reconciliation may reclaim a physical object once its identity is proved. This closes the replicated first-open gap without adding MS traffic to ordinary appends. [Current group transitions](../../src/metaserver/groups.cc)

## Write, recover and read

The writer validates the entire request, splits it by group and stripe, then submits only the required slots. Each receipt must match the unit's target, Chunk ID, UID, expected local offset and acknowledged length. A Checkin publishes progress asynchronously. Losing a reply after submission can leave an uncertain result. The handle returns `OutcomeUnknown` and stops issuing writes until the existing recovery protocol resolves ownership. Checkin, Freeze, Seal and reopening must use the same unit offsets as Append.

For AW with packet size `P` and stripe size `S = k * P`, group-relative logical EOF `n * S` seals each formal Chunk at `n * P`. The present non-UAW fallback in `UnitEnd` would seal it at the whole group length. Extend the lease closer to freeze the old AW units and consider only the common complete-stripe prefix covered by stable, healthy observations from the expected instances. Preserve the last Checkin as a floor and leave conflicting evidence pending. One fanout can complete on only some units. A reader having enough equations to decode a previously adopted stripe does not authorize publishing a new EOF. [Current seal extents and fencing](../../src/metaserver/lifecycle.cc) · [UAW recovery](../../src/metaserver/lease_closer.cc)

PRead keeps the complete compact map from Open, the existing EOF refresh rule and the one-CS healthy path for each contiguous unit slice. On a retriable source failure, reserve time for alternate reads within the caller's deadline. Pin the group, placement and adopted byte range during fallback. A compact slot mask can identify replicas known to cover that range, including after an uncertain writer close. Bind degraded-read source bytes to the eligible physical instance and revision. The EC decoder takes CRC-checked slices at the same stripe and byte columns. For UAW tails, fetch and cache detailed recovery evidence by group and version on demand. Validate the redo chain, relevant valid ends and reconstructed tail digest. Insufficient evidence returns an error with zero valid bytes. Public PRead continues to address logical Chunk IDs.

## Make ChunkServer independent of Blob policy

Before this change, the Create flags, header decoder and local metadata validated the mode and shard number. The AW profile only accepted shard indices below nine. The former CS repair implementation chose a source algorithm from this profile, hardcoded 6+3 and rejected UAW. Both dependencies matter even though the foreground Append and Read implementations already operate on bytes. [Create profile](../../include/kytestore/client/chunk_profile.h) · [Header](../../include/kyte/protocol/chunk_header.h) · [Repair source selection](../../src/chunkserver/chunk_repair.cc)

- Pass local capacity and allocation options to Create and return the generated UID. Allow an optional opaque diagnostic tag in the physical header. Tools can display mode and ordinal. A missing or unfamiliar tag in a CRC-valid header must not change I/O, recovery, repair eligibility or placement.
- Separate physical invariants from diagnostic fields in Create flags, journal, checkpoint, header matching, peer descriptors and inspection tools. Continue checking header/page CRC, format, Chunk ID, local UID, capacity and lifecycle revisions. Change affected wire or on-disk format versions and their tests together.
- Keep local damage detection, bandwidth limits, verified range replacement and atomic whole-Chunk installation in CS. Place topology selection and layout-specific byte reconstruction in the distributed repair client/worker. It consumes the MS seal and placement decision and supplies verified target-unit bytes. CS maintenance can initiate that work and validate the target revision again before installation. Preserve the existing sealed repair cases when replacing the fixed 6+3 source path. Foreground failover reads can complete independently of background repair.

## Implementation and acceptance

| Step | Deliverable | Verification |
|---|---|---|
| 1 | Share layout/progress types, make CS Create and recovery policy-independent, and generalize group activation | Check 3, 11 and 14 targets for Replica3, AW 8+3 and UAW 8+3. Lose Create and Commit replies, restart before activation and verify a successor can write. Cover existing CS repair and journal/checkpoint recovery. |
| 2 | Add AW to the shared write path and direct PRead | Byte-compare Replica3 and EC 4+2/8+3. Test multi-stripe input, group rotation, reads crossing packets and groups, rejected AW writes followed by a valid append, and unaligned UAW tails. |
| 3 | Close the failure paths for published reads and lost writers | Pause the primary replica, lose up to `m` formal EC units, exceed the decoding budget, and test damaged or mixed-version redo. Kill a writer before Checkin with only part of a stripe on disk. Exercise synchronous and asynchronous calls against independent expected bytes. |

Use the real MySQL and SPDK AIO fixture for end-to-end gates. Verify that healthy in-range reads and steady-state appends can proceed with cached routing during a valid lease, and that the common code adds no per-request MS round trip. [Integration fixture](../../tests/ut/run_blob_cluster.py)
