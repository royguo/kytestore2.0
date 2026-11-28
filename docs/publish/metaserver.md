# MetaServer control API

MetaServer owns Blob names, writer leases, mappings, seal decisions, authoritative trim ranges and maintenance work. Link the in-process `kyte_metaserver` target and supply a transactional metadata store, a RootServer membership Client and a ChunkServer control Client. All MS instances serving a namespace must share the same store, clock and layout configuration. An embedded host obtains its API from `MetaServer::Api()` and calls `Service::Maintain` for discovery and `Service::ProcessReplicaWork` for physical work. The standalone network host drives both independently. The MySQL store is available to embedded hosts. The network host serves Create, Lookup, Stat, read views, mapping pages, writer sessions, progress, group creation, rotation and Close. It verifies CS heartbeats against RS. [Host](../../include/kyte/metaserver.h) · [Dependency contracts](../../include/kyte/meta/store.h)

| Area | Methods | Contract |
|---|---|---|
| Namespace | `CreateBlob`, `LookupBlobId`, `HardLinkBlob`, `RenameBlob`, `UnlinkBlob`, `ListBlobNames`, `DeleteBlob` | Create atomically allocates the ID and first name without contacting a disk. Names can share one Blob. Delete requires a single remaining name. Removing the last name hides the Blob and starts reclamation. |
| Sessions | `CreateSession`, `RenewSession`, `CloseSession` | Leases use store time. Replaying a renewal returns the remaining lifetime. Session loss fences previously authorized writers. |
| Reads | `OpenRead`, `StatBlob`, `GetChunks` | OpenRead returns a complete read-routing snapshot in one RPC, through the last confirmed active-tail byte. MS checks scope, boundaries and group placement in a single transaction. Large maps use consecutive CRC-checked frames on the same connection after commit. GetChunks still offers paged, detailed group records and Stat reports the visible boundaries. |
| Writes and barriers | `OpenWrite`, `CheckinChunk`, `SyncWriter`, `CloseWriter` | One writer epoch controls an active group. Checkin validates per-slot evidence. Rotation records a boundary and successor together. Sync validates a writer snapshot and its active-unit flush mask. It records the durable watermark once prior sealed groups have all required receipts. Pending physical receipts return Busy and leave the writer available. A close with an uncertain append starts tail recovery. |
| Group activation for every policy | `PrepareChunk`, `CommitChunk` | Stage at most one private candidate. Commit validates the previous group and atomically installs the successor. It can retain the sealed predecessor with its protected tail or adopt a verified copy of the tail in the successor. |
| Range changes and retries | `TruncateBlob`, `FTruncateBlob`, `QueryOperation` | Tail truncation uses an absolute EOF. Front truncation keeps the target group and its predecessor and returns the actual retained start. Query recovers a control decision by operation identity and arguments. |
| Disk observations and work | `Heartbeat`, `RequestChunkCheck`, `ReportReplicaState`, `GetRepairTopology`, `GetDiskRepairTopology`, `WatchInstallation`, `AuthorizeInstall`, `RecordChunkTrim`, `ClaimWork`, `ReportWork` | Validate disk sessions, report sequence, seal and trim revisions, target identity and worker claim generation. Repair consumes the current sealed plan, eligible sources and complete trim ranges. |

The SDK-facing control contract covers catalog, sessions, reads, writer progress and atomic group changes. Ordinary Append and PRead use a cached plan and contact CS. The control API carries metadata and receipts. [Blob Client](../../include/kyte/meta/client.h) · [Maintenance Client](../../include/kyte/meta/maintenance.h) · [Shared types](../../include/kyte/meta/types.h)

### Choosing disks for a new group

| Blob layout | Physical slots | Independent nodes required |
| --- | --- | --- |
| Replica with R copies | R replicas | R |
| EC AW with D data and P parity units | D data + P parity | D + P |
| EC UAW with D data and P parity units | D data + P parity + P redo | D + 2P |

MS samples one eligible disk uniformly per slot, then excludes every disk on the selected node for the rest of the group. A node with three eligible disks has three times the first-slot probability of a single-disk node. Disk ID order and the role of a slot confer no preference. Shortage returns `Unavailable` with the required node count and the available node and disk counts. CreateBlob can still reserve the name and Blob ID. Placement takes place at OpenWrite or PrepareChunk. The selector uses node identity as its failure domain. [Placement policy](../../include/kyte/meta/placement.h)

Each MS refreshes a complete, paginated RS disk directory on its discovery thread, every five seconds by default (`--placement-refresh-ms`). A cold allocation can load the directory on demand. Concurrent callers share a single refresh. A snapshot expires at the earliest included placement lease or two refresh intervals, whichever comes first. Disks that decline new groups stay discoverable for existing data. CS enforces its own write watermark at submission. [Directory publication](../../src/metaserver/placement_directory.cc)

The Blob ID and mutation ID seed the ordered choice. The serializable candidate transaction persists the exact slots, endpoints, group ID and creation tag. Replaying that decision on another MS uses the stored candidate. The SDK checks each target's disk identity when it connects. Append and PRead within a known group use the existing mapping. [Group allocation](../../src/metaserver/groups.cc)

The metadata store must provide serializable point and range access within a namespace, invoke each transaction callback at most once per attempt and preserve the distinction between rollback and a lost commit reply. [Store contract](../../include/kyte/meta/store.h)

### Publishing a group

```mermaid
sequenceDiagram
    participant SDK as Writer SDK
    participant MS as MetaServer
    participant DB as Metastore
    participant CS as Selected ChunkServers
    SDK->>MS: OpenWrite or PrepareChunk
    MS->>DB: Record the candidate, creation tag and writer epoch
    MS-->>SDK: Candidate placement
    SDK->>CS: Create physical units in parallel
    CS-->>SDK: Per-disk instance identities
    SDK->>MS: CommitChunk with the staged evidence
    MS->>DB: Atomically publish the group and Blob boundary
    DB-->>MS: Commit confirmed
    MS-->>SDK: Active group and absolute append offset
    SDK->>CS: Append data and required protection
    CS-->>SDK: Per-unit receipts
```

Readers observe published placements. A prepared successor becomes visible when MS commits the transition. The writer tracks acknowledged bytes locally and checks in its progress for independent readers. A repair in a sealed predecessor can advance the read-map version independently. Writer operations validate the live session and epoch, current group or transition predecessor, placement revision and sealed prefix.

### Replica health in published routes

MS keeps the slot mask that covers the adopted EOF in the group record. A CS observation can withdraw a damaged or logically deleted instance from new read maps. A healthy report can restore observed health within that coverage. MS also stores a 64-bit isolation mask. An isolated binding must pass an MS inspection or a verified replacement before it can enter a fresh route. The full read map and sealed range pages use the same mask. Repair source selection also requires a bound UID and a durable seal, and excludes the repair target. Existing reader snapshots see a change on their next map refresh. [Eligibility policy](../../src/metaserver/replica_health.cc) · [Read map](../../src/metaserver/read_map.cc)

MS verifies the disk session and physical binding before accepting a report. A change in published eligibility advances the Blob map version and, for a sealed group, the repair-source revision in the same transaction. Replaying the report preserves both versions. MS remembers damage reported on an active group and queues the repair at seal. The physical worker calls CS outside the transaction and returns installation evidence. MS validates the claim, instance, seal revision and full readable extent before adopting an installation. [Replica transactions](../../src/metaserver/replicas.cc) · [Work queue](../../src/metaserver/maintenance.cc)

### Investigating an unreachable unit

The internal `RequestChunkCheck` call identifies a Blob, group, slot, node, disk, physical unit ID and local UID. A matching hint creates or joins a durable task. A changed binding returns `Conflict`. Repeated MS physical-operation failures also schedule an inspection. The worker resolves the disk through RS and probes the named unit outside MySQL. An authoritative RS reply that the disk is absent or offline counts as a failed check. A failed call to RS or the metastore leaves the decision pending. [Checking and publishing bindings](../../src/metaserver/replica_isolation.cc)

MS records the first observed failure on the metastore clock. Repeated direct evidence withdraws the slot from new read maps and repair sources. A returning unit must match the bound identity, phase and readable extent. A sealed unit must also match the exact seal time, revision and length. A recovering active unit must present its writer epoch and `freeze_operation_id`. A probe does not supply the Lease Closer's Freeze receipt. [Work dispatch](../../src/metaserver/maintenance.cc) · [Physical inspection](../../src/metaserver/chunk_control.cc)

Set `--missing-chunk-grace-ms` on each MS. The default is 60000 and the setting takes effect at process startup. It controls the earliest replacement attempt after the first direct failure. The next scheduled check, available donors and a spare determine when replacement can finish. A live writer can resume on the same active group and UID after a verified return. An already ambiguous Append requires writer recovery. Writer lease expiry and the grant of a new epoch are separate decisions. Once the grace period has elapsed, a sealed group with reconstructible bytes can reserve a fresh unit on a spare node. The new binding becomes visible after the destination verifies and journals the sealed instance. MS publishes the new UID, target, read-map version and source revision together and queues a conditional deletion for the detached instance. If the authority changes during staging, MS cancels that assignment. The original group and creation revision embedded in UAW redo stay stable across moves. [Repair contract](replica-repair.md)

```mermaid
sequenceDiagram
    participant MS as MS worker
    participant DB as MySQL
    participant Old as Original CS
    participant New as Spare CS
    MS->>Old: Probe the bound unit
    MS->>DB: Record isolation and next check
    MS->>DB: Reserve a fresh sealed repair target after grace
    MS->>New: Schedule installation
    New->>MS: Fetch seal decision and eligible donors
    New->>New: Copy or decode, then verify by local readback
    New->>MS: Authorize one staging UID against current revisions
    New->>New: Commit local installation
    MS->>New: Inspect installed UID, revision and extent
    MS->>DB: Publish the new binding and enqueue old UID cleanup
    MS->>Old: Delete the detached UID when reachable
```

A private unit accepts one local UID. Replaying that authorization is safe if its reply is lost. If an authorized staging object disappears before its local journal commits, MS retires that assignment and allocates a new unit ID. A full spare disk triggers reselection immediately. An unreachable spare stays under observation for the grace period. [Inspection and publication](../../src/metaserver/replica_isolation.cc)

Both OpenRead and GetChunks derive eligibility from the same group body. OpenRead fetches up to 128 group bodies per SQL batch. GetChunks issues one batch for the requested page and uses the extra mapping key only as a cursor. Neither read path queries maintenance tickets. [Catalog](../../src/metaserver/catalog.cc) · [Group batch measurements](../benchmarks/metaserver.md#metaserver-group-fetch)

### Interrupted physical creation

MS records one random nonzero creation tag with each private placement before the SDK sends Create. On retirement, its indexed work queue probes each unbound planned target. The CS returns its local UID only for the matching tag on the expected node and disk. MS persists that UID and enqueues conditional Delete in the same transaction. Retrying the delete after a lost reply uses the recorded UID. An unrelated replacement survives either a tag mismatch or a UID mismatch. A missing unbound unit might still be created by a delayed request. Its probe stays pending, with jittered exponential backoff up to 30 minutes. Recovery does not require a cluster inventory scan. [MS cleanup](../../src/metaserver/maintenance.cc) · [Physical work client](../../src/metaserver/chunk_control.cc)

Inspect a single MS process with `kytestore_metaserver metrics --rootserver-endpoints=127.0.0.1:9700 --endpoint=127.0.0.1:9800`. The output is OpenMetrics text. The physical-work counter uses fixed operation and outcome labels. A retry counts a failed physical attempt recorded by MS. Unconfirmed counts an attempt whose result MS could not record. The process log includes the task, Blob, group, unit, decision revision and target identity on sampled failures.

## MySQL storage

Build with `KYTE_ENABLE_MYSQL=ON`. For schema provisioning, call `RootServerClient::Discover`, construct `MysqlMetadataStore(options, view.namespace_id)` and invoke `ApplySchema()`. The physical MS schema is shared across namespaces. For a network host, pass `MetaServerNetworkOptions` with the RS seeds and the MS listener address, along with the database settings and CS control Client, to `MetaServer::Initialize`. `Start()` opens the listener and schedules discovery. The host retries missing RS or storage dependencies and publishes its endpoint after binding the discovered namespace and verifying storage. Its default heartbeat interval is 60 seconds. The C++ service receives the namespace as an immutable constructor argument. [Network host](../../include/kyte/metaserver.h) · [Database settings](metastore.md)

Every MS call, including session creation, carries the namespace issued by RS. A mismatched namespace is rejected before accessing Blob metadata. The high word of a newly allocated BlobId is the namespace, and the low word is the next sequence in that namespace. Creating a Blob commits its metadata in MySQL. It issues no CS allocation. CS heartbeats resolve the reporting disk and current session with one indexed RS lookup. [Catalog](../../src/metaserver/catalog.cc) · [Network dispatch](../../src/metaserver/control_rpc.cc)

Schema version 8 uses the InnoDB primary key `(namespace_id, record_key)`. The binary key orders record type, unsigned owner, unsigned index and exact name bytes. The service maintains its name, reverse name, Blob, group, mapping, session expiry, operation and work entries in this index. Point lookups and bounded forward or reverse scans lock the corresponding keys and gaps. Each versioned body includes a CRC32C over its namespace, key and payload. A damaged or misplaced body returns `Corruption`. A missing SQL table returns `Unavailable`. A missing business key can return `NotFound` only after a successful database read.

A mutating transaction takes a savepoint before its first change. A definitive business rejection can discard tentative modifications and commit just its original decision. Storage failures abort the transaction. A lost commit acknowledgement returns `OutcomeUnknown` with the database cause. A fresh MS can query the decision before replaying it. The store invokes the callback at most once per attempt. Database time supplies lease timestamps. The configured socket and lock waits can outlast an individual RPC budget. An expired budget detected before COMMIT rolls back the transaction. [Transaction implementation](../../src/metaserver/mysql/store.cc) · [Recovery tests](../../tests/ut/run_mysql_ms.py)

## Retrying an operation

Keep the same operation ID, method, scope and business arguments when retrying a control mutation on either MS. The public SDK uses a read-only operation query after an accepted final Unlink or Delete. The query verifies the original method, BlobId and argument digest against the durable receipt. A new binding can reuse the retired name while the original writer fence finishes. State changes, the original result and any resulting work commit together. A failed pre-commit transaction rolls back. If a commit reply is lost, the caller may receive `OutcomeUnknown` and replay the mutation. An argument mismatch returns `Conflict`. An `OK` call carrying `Pending` requires another attempt or operation query before the SDK can complete the public operation. Missing, pending and completed decisions have distinct types. Checkin uses its writer epoch and monotonic receipts. [Decision handling](../../src/metaserver/service.cc)

MS builds its placement index from ordered RS pages of up to 1,024 disks. The background directory walk has a total budget of two refresh intervals or three seconds, whichever is greater, capped by the next heartbeat. Each RS call still has a three-second cap. Only a complete directory becomes visible, and leases that expired during the walk are excluded. Writers reuse the published index. [Directory reader](../../src/metaserver/placement_directory.cc) · [Discovery loop](../../src/metaserver/metaserver.cc)

## Closing an expired writer

The network host scans the ordered session expiry index once per second, using the metastore clock. Create and renewal update the session and its expiry key in one transaction. Explicit Close marks the session inactive immediately. Each scan visits at most 16 expired sessions and 16 owned Blobs in total. A persisted cursor continues a large session on the next turn. Prefix reclamation also detaches up to 16 released mappings per turn. Independent MS instances share these indexes. [Lease closer](../../src/metaserver/lease_closer.cc)

```mermaid
sequenceDiagram
    participant MS as Any MetaServer
    participant DB as Metastore
    participant CS as ChunkServers
    MS->>DB: Recheck expired owner and committed active group
    MS->>DB: Persist freeze operation ID and per-slot work atomically
    loop As physical receipts arrive
        MS->>CS: Freeze exact disk and UID with writer epoch and freeze operation ID
        CS-->>MS: Journal sequence, stable length, health, readable extent
        MS->>DB: Record the observation under the current claim
    end
    opt Nonempty common redo stream
        MS->>CS: Read frozen data and redo equations at the selected cut
        MS->>MS: Verify the reconstructed tail digest outside the transaction
    end
    alt Sufficient evidence
        MS->>DB: Publish EOF, release writer and enqueue final seals atomically
        MS->>CS: Seal each unit at its decided end using the freeze token
    else Unavailable or conflicting evidence
        MS->>DB: Retain the old view and schedule a retry
    end
```

Only a committed active group contributes bytes. A session holding only a private candidate can release its writer immediately. Its candidate enters the reclamation queue. A physical worker claims one ready unit at a time, runs RPCs outside the transaction and checks the claim generation on report. If a coordinator dies after Freeze, its successor uses the same physical token. Failures use capped, jittered backoff, with no overall recovery expiry. Membership heartbeats and discovery continue while this worker waits for storage. A confirmed empty frozen instance receives Seal at zero before Delete. A planned instance with no verified UID remains pending for reconciliation. [Work execution](../../src/metaserver/maintenance.cc) · [Finalization](../../src/metaserver/lifecycle.cc)

MS evaluates each receipt against the original placement, UID, epoch and freeze operation. The last accepted Checkin sets a lower bound. The read map, EOF, writer release and final seal decisions become visible in the same transaction. Existing readers can keep reading their published prefix during recovery. A successor creates a fresh group at the adopted offset. Already isolated slots retain their direct-inspection backoff when MS schedules the freeze. A matching durable Freeze receipt survives retry backoff. A successful direct inspection can restore its vote immediately, including after an MS restart.

| Layout | Evidence for takeover |
| --- | --- |
| Replica with N copies | A strict majority of the original N must agree on EOF. Multiple copies compare SHA-256 over the suffix after Checkin. Any slot can supply the winning evidence. Only agreeing copies enter the initial read route. |
| EC AW with D data rows | At least D distinct frozen formal rows must cover each adopted whole stripe. The D-th largest complete packet count gives the recoverable prefix. |
| EC UAW | Whole stripes use the same formal-row rule. A partial stripe also needs a bound redo record and enough independent data and redo equations. An MS worker reads a bounded window from each selected redo, reconstructs the logical tail, verifies its SHA-256, and publishes only matching routes. Unwritten rows in the partial stripe are known zeros. If every redo is unavailable, a frozen first data row ending exactly at the complete-stripe boundary can exclude a subsequent acknowledged partial stripe. |

An unconfirmed suffix can survive when the same evidence proves it readable. Insufficient evidence keeps the acquisition pending. Until a successor takes ownership, an excluded unit can rejoin the sealed historical group by consuming the original freeze token and final seal. Replicas verify the adopted suffix, partial EC data rows verify their fragment, and redo units verify the versioned window and parity equation. Granting the next writer epoch atomically retires bindings still excluded from that decision. Their late receipts lose authority. On return, cleanup inspects and deletes the old UID. Healthy certified copies remain readable and a new writer appends to a fresh group. A replacement from repair follows the existing conditional installation protocol. Recovery tasks, hashes and rechecks run on the maintenance path. [Quorum policy](../../src/metaserver/frozen_quorum.cc) · [UAW verification](../../src/metaserver/tail_verification.cc) · [Finalization](../../src/metaserver/chunk_control.cc)

## UAW layout version 2

UAW is enabled by default. The Blob's persisted geometry determines the roles, packet size, Reed–Solomon rows and receipt boundaries for subsequent groups. A group has `k` data units, `m` parity units and `m` redo units. Its plan binds each slot to a disk and a physical Chunk ID. Completing a stripe retires its logical redo window. The physical redo streams continue from their own EOF. A sealed unaligned group retains the redo window of its adopted tail. Successful normal appends use direct I/O. Durable physical Seal receipts are collected separately. A candidate can either use the existing durable-tail-transfer protocol or start empty at the exact end of a retained sealed predecessor. The SDK uses the latter when switching groups. [Validation and publication](../../src/metaserver/groups.cc) · [Redo format](../../include/kyte/protocol/uaw_redo.h)

The per-stream recovery window follows the group's geometry. With stripe size `S`, fragment size `F`, redo count `m` and trailer size `T`, its byte limit is `min(S + ceil(S / 4096) * T, 2 * F + T + floor(2 MiB / m))`. For 8+3 with 64 KiB fragments this is 539,520 bytes. The SDK snapshots when another delta would exceed the limit or cross a fragment. Physical redo capacity still limits the stream and can trigger group rotation. The writer, reader, MS and repair client use the same policy. Upgrade these components together. The MS data RPC uses envelope `KBI7`, and UAW plans require layout 2. [Redo window policy](../../include/kyte/protocol/uaw_redo.h)

With MySQL and Photon enabled, the release includes `kytestore_metaserver`. Set the same MySQL connection environment as RootServer, then run the following commands with the RS seeds for this cluster. MS record format 8 persists frozen tail verification, conditional readmission and successor placement hints alongside the group and work tickets.

MySQL schema 9 widens the binary record key to 1041 bytes to index a complete 1024-byte Blob name. Run `schema apply` before serving. It preserves existing format-8 records and can resume after the column change. Older row formats require a fresh MS database. The composite primary key needs 1049 bytes. InnoDB DYNAMIC rows support it with a page size of at least 8 KiB. [MySQL index limits](https://dev.mysql.com/doc/refman/8.4/en/innodb-limits.html)

```sh
kytestore_metaserver schema apply --rootserver-endpoints=127.0.0.1:9700
kytestore_metaserver serve --rootserver-endpoints=127.0.0.1:9700 --port=9800
```

A disk resolves its sealed repair topology through the network host, including physical UIDs, slot roles, geometry, protected tail and discard revision. Before a whole-unit journal switch, it registers a durable installation observation in MS. The standalone worker verifies the healthy installed instance and its sealed extent on the bound disk, then publishes the replacement UID transactionally. Remote inventory reconciliation remains pending. [Standalone host](../../tools/metaserver.cc) · [Physical work](../../src/metaserver/chunk_control.cc)
