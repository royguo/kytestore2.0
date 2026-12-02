# MetaServer metadata access

Blob creation on PostgreSQL and MySQL, catalog growth, index access, SDK open and contention with isolation updates. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| fcb8aa5 through 604131e, PostgreSQL schema 29 | [Bounded reclamation, Delete receipts and exact-key removal](#reclaim-pipeline) | 2026-12-02 |
| fcb8aa5, PostgreSQL schema 29 | [Space reclamation and writer replay costs](#reclaim-and-writer-replay) | 2026-12-02 |
| d4e831a, PostgreSQL schema 29 | [Physical Seal dispatch, receipt batching and PostgreSQL capacity](#physical-seal-bottleneck) | 2026-12-02 |
| 607eb5c, 4956f62 and a60cc7b, PostgreSQL schema 29 | [Closed writer Session turnover and the 100-node Seal budget](#closed-session-turnover) | 2026-12-02 |
| df41a9d, PostgreSQL schema 29 | [Single-MS disk throughput and Session maintenance budget](#single-ms-disk-budget) | 2026-12-02 |
| 5ecd3ae, PostgreSQL schema 29 | [Group-local physical Seal claims on 100 storage nodes](#group-seal-claim-workers) | 2026-12-02 |
| 5cb35e8, PostgreSQL schema 28 | [One MS serving 100 storage nodes and the catalog cost per operation](#hundred-storage-nodes) | 2026-12-02 |
| 85ae05f and aa1deab, PostgreSQL schema 28 | [First OpenWrite with the selected Sync, Close and Seal changes](#first-openwrite-review) | 2026-12-02 |
| afa47fe service, 8674eef driver, PostgreSQL schema 28 | [Atomic batch Sync and single-node capacity under concurrent writers and readers](#private-sync-capacity) | 2026-12-02 |
| 06417ea service, e8abd1d driver, PostgreSQL schema 28 | [Synchronized Close and single-MS CPU capacity](#synchronized-close-capacity) | 2026-12-02 |
| f485335 baseline, 833d9a9 server, PostgreSQL schema 28 | [CloseHandle, CPU and durable Seal throughput](#close-publication-locks) | 2026-12-02 |
| b528268, PostgreSQL schema 28 | [RPC telemetry and disk-local Seal batches](#ms-rpc-observability) | 2026-12-01 to 2026-12-02 |
| 0d0d332, PostgreSQL schema 28 | [Single MetaServer throughput against PostgreSQL](#single-ms-pg-capacity) | 2026-12-01 |
| 89614ae and 8123383, PostgreSQL schema 28 | [Receipt ID bounds and their dependence on worker count](#seal-id-range) | 2026-12-01 |
| e735698 and 89614ae, PostgreSQL schemas 27 and 28 | [Indexed task families, Close and reclamation](#task-family-catalog) | 2026-12-01 |
| 711e831 and f79e271, PostgreSQL schema 22 | [Three-parameter catalog writes and the cost of a work claim](#prepared-kv-claim) | 2026-12-01 |
| 711e831 and f3e9a5b, PostgreSQL schema 22 | [Single-MS prepared statements, batch writes and task round trips](#postgres-prepared-physical) | 2026-12-01 |
| 67440d4 and 5607d34, PostgreSQL schema 22 | [PostgreSQL and MS bottlenecks with explicit physical depth](#postgres-ms-attribution) | 2026-12-01 |
| cebef77, PostgreSQL schema 22 | [Automatic physical depth by MS memory budget](#physical-memory-sizing) | 2026-12-01 |
| e17d683 and 94fe8e9, PostgreSQL schema 22 | [Photon scheduling for physical maintenance](#photon-physical-scheduler) | 2026-12-01 |
| 56289ef and 77f9687, PostgreSQL schema 22 | [Bounded physical claims and foreground isolation](#background-claim-capacity) | 2026-12-01 |
| 679dbc6, PostgreSQL schema 22 | [Foreground publication and physical work under load](#range-worker-capacity) | 2026-12-01 |
| 97258ad and ad8343e, PostgreSQL schema 19 | [MS-owned physical Seal after Close](#worker-owned-seals) | 2026-11-30 |
| d00c2f9 working tree, PostgreSQL schema 19 | [Seal receipts with process-only deletion logging](#seal-process-log) | 2026-11-30 |
| d00c2f9, PostgreSQL schema 18 | [SQL commands and row waits in a disk Seal report](#disk-seal-sql) | 2026-11-30 |
| d00c2f9, PostgreSQL schema 18 | [MetaServer capacity with PostgreSQL on disk and tmpfs](#ms-postgres-capacity) | 2026-11-30 |
| 5f54c94, PostgreSQL schema 18 | [Writer Seal receipts at the 128-disk target](#writer-seal-capacity) | 2026-11-30 |
| ec1f489 and 2f97550, PG schema 18 | [Single-pass private Group publication at Close](#single-pass-group-publication) | 2026-11-30 |
| e15f2f5 and f1c2ab6, PG schema 18 | [Adaptive Group reservations and physical Seal capacity](#adaptive-group-reservation) | 2026-11-30 |
| 73fa787 and ab5b345, PG schema 15 | [Physical Seal claims, worker count and disk client reuse](#batched-physical-seal) | 2026-11-30 |
| 1cbecd1, PG schema 15 | [Single-node MS throughput against the EC_UAW 4+2 target](#single-ms-uaw4-2) | 2026-11-30 |
| 5f3cd2f, PG schema 15 | [EC_UAW 4+2 capacity and Seal throughput](#uaw4-2-capacity) | 2026-11-30 |
| a5c86c1, PG schema 15 | [Group-local lifecycle revisions and transaction costs](#group-local-decisions) | 2026-11-30 |
| e3c28ae, PG schema 14 | [Successor command costs and lifecycle decision scope](#postgres-group-command-audit) | 2026-11-30 |
| 43a0ced and e3c28ae, PG schema 14 | [Optimistic successor registration](#optimistic-successor-prepare) | 2026-11-30 |
| 8887acc, PG schema 14 | [Foreground transaction counts for a new group](#postgres-group-transaction-counts) | 2026-11-30 |
| 02ffad2, PG schema 14 | [Chunk Group preparation, publication and rotation](#postgres-group-operations) | 2026-11-30 |
| 19e94a1 → bc6e478, PG schemas 13 and 14 | [PostgreSQL CreateBlob through two MetaServers](#postgres-create-rpc) | 2026-11-29 |
| 5281f7e, MS schema 13 | [Placing ID reservations in the catalog](#allocator-placement) | 2026-11-29 |
| 130b876 working tree, MS schema 13 | [Typed ID ranges for Chunk Group placement](#schema13-typed-id-ranges) | 2026-11-28 |
| 130b876 working tree, MS schema 12 | [InnoDB buffer pool and SDK metadata reads](#schema12-mapping-buffer-pool) | 2026-11-28 |
| 130b876 working tree, MS schema 12 | [MySQL, PostgreSQL and FoundationDB catalog transactions](#group-catalog-engines) | 2026-11-28 |
| 130b876 working tree, MS schema 12 | [Production Chunk Group transactions](#group-publication-landed) | 2026-11-28 |
| 130b876 working tree, MS schema 12 | [Preparing and publishing Chunk Groups](#chunk-group-publication) | 2026-11-28 |
| 130b876 working tree, MS schema 12 | [CreateBlob with one or three catalog tables](#create-blob-catalog-tables) | 2026-11-28 |
| 130b876 working tree, MS schema 12 | [Blob ID range allocation and handoff](#schema12-blob-id-ranges) | 2026-11-28 |
| 130b876 working tree, MS schema 11 | [Concurrent CreateBlob, route snapshots and work claiming](#schema11-lock-optimization) | 2026-11-28 |
| 130b876 working tree, MS schema 11 | [Locks shared by Blob creation and physical work](#schema11-create-work-locks) | 2026-11-28 |
| 130b876 working tree, MS schema 11 | [Primary-key coverage for 26 production query shapes](#schema11-index-coverage) | 2026-11-28 |
| 130b876 working tree, MS schema 11 | [Physical table boundaries and receipt key encodings](#schema11-table-layout) | 2026-11-28 |
| 130b876 working tree, MS schema 11 | [Collector, foreground interference and index/PK review](#schema11-gc) | 2026-11-28 |
| 130b876 working tree, MS schema 10 | [Access path for the proposed metadata GC due index](#metaserver-gc-due-index) | 2026-11-28 |
| 130b876 working tree, MS schema 10 | [Metadata retained after Blob deletion](#metaserver-history-growth) | 2026-11-28 |
| 0dc0c5a working tree | [Complete Blob read map size](#blob-read-map) | 2026-11-25 |
| 0dc0c5a, MS record format 7 | [MetaServer group-body fetch under concurrent isolation updates](#metaserver-group-fetch) | 2026-11-25 |
| 0dc0c5a working tree | [MySQL cost of creating an empty Blob](#metaserver-create) | 2026-11-24 |
| 61e674ca and schema probe | [MetaServer index probe](#metaserver-index-probe) | 2026-11-24 |
| 0dc0c5a working tree | [Blob mapping lookup through MetaServer and MySQL](#metaserver-mapping) | 2026-11-24 |

<a id="reclaim-pipeline"></a>

## Foreground Close and physical space reclamation

On December 2, 2026 we compared main at `fcb8aa5` with three cumulative candidates on one 32-vCPU
Xeon Platinum 8582C VM. Clang 16 and libc++ built the services. Each run used a fresh PostgreSQL
15.19 database on tmpfs with fsync and synchronous commit enabled, 512 MiB shared buffers and a
1 GiB WAL size setting. One MS used 24 RPC workers, 24 foreground PG connections, four physical
claim workers and depth 128. The RS, MS listener, catalog scheduler and physical workers were real.
The capacity runs modeled a 1.5 ms asynchronous CS reply. A separate SPDK AIO test measured actual
allocation and checked data through the public SDK.

### Reclamation with foreground traffic

Each small trial published four full 4 GiB EC_UAW 4+2 Blobs, waited for 512 successful Seals and
then deleted the Blobs or truncated each to zero. A Group covers 256 MiB of logical data across
four 64 MiB data Chunks, two parity Chunks and two redo Chunks. Sixteen concurrent RPC clients
closed 400 separate pre-opened empty writers at 200 arrivals/s during retirement. The directory
contained eight nodes with sixteen disk registrations per node. A fresh database was used for each
cell in each of two sweeps, in opposing order. The driver submitted each release through the MS
service and timed foreground writers through the network RPC listener. Ranges below span both trials.

| Cumulative revision | Delete, seconds to issue all work | Delete, seconds to confirm all UIDs | Truncate, seconds to confirm all UIDs | Foreground short Close p99 across both paths |
|---|---:|---:|---:|---:|
| `fcb8aa5` baseline | 20.14–20.20 | 20.14–20.20 | 16.21–16.25 | 11.22–15.11 ms |
| `cff16c9` rotate Blobs and run extra bounded turns | 1.02–2.17 | 7.29–8.36 | 7.13–7.26 | 13.65–15.16 ms |
| `68419c7` also batch healthy UID-bound Delete receipts | 1.07–1.14 | 1.20–1.22 | 1.21–1.23 | 13.52–15.55 ms |
| `604131e` also delete exact catalog keys per page | 1.04–1.13 | 1.16–1.22 | 1.05–1.31 | 8.50–8.83 ms |

The first change moves retirement off the one-second cadence during backlog. The second removes the
per-slot transaction bottleneck exposed by that faster producer. On the final candidate the largest
sampled age of an eligible physical Delete across the small trials was 167 ms. The observer reads
the oldest currently due ticket every 10 ms. A re-leased ticket has a new due time. Every original UID
must reach the simulated disk, every pending deletion revision must clear or be collected, and the due
index must drain. This oracle works when GC collects completed rows between samples. The paired runs
used a two-second first claim lease to bound contention retries. [Paired queue and latency samples](samples/metaserver/604131e-reclaim-queues.csv)

With the production 30-second first lease, separate Delete and Truncate runs confirmed all 512 UIDs
in 1.26 s and 1.28 s respectively. These two correctness runs are excluded from the paired ranges.
[Production-lease samples](samples/metaserver/604131e-reclaim-production-lease.csv)

A second pair of trials released 32 Blobs at once, totaling 512 Groups and 4,096 physical Deletes.
Delete retired 195 Groups/s and confirmed 1,523 units/s. Truncate retired 189 Groups/s and confirmed
1,469 units/s. Short Close p99 was 8.79 and 8.45 ms respectively. At 800 new full Blobs/s and a
1% removal rate the budget is 128 Groups/s and 1,024 Deletes/s. These bursts exceed that removal
budget in isolation. Simultaneous sustained ingress and reclamation on deployment storage still need
qualification. [Large backlog samples](samples/metaserver/604131e-reclaim-queues.csv)

### Database work by operation

The instrumented service driver counted libpq sends, including transaction boundaries and statement
preparation, in two fresh catalogs per revision. The two runs recorded the same counts for the
listed calls. The Group and Mapping keys use the existing namespace/record-key primary key.

| Operation | Baseline sends | Final sends | Committed transactions, before → after |
|---|---:|---:|---:|
| 32 successful UID-bound Delete receipts | 352 | 9 | 32 → 1 |
| Close after using 0 / 1 / 8 / 16 of 16 grants | 30 / 32 / 25 / 17 | 15 / 18 / 18 / 17 | 1 → 1 |
| Truncate 1 / 16 / 256 whole Groups | 16 / 31 / 276 | 16 / 16 / 22 | 1 → 1 |

The 256-Group cut executed two mapping DELETEs of 128 exact keys each. Validation, detached jobs and
the revised Blob view commit together. PostgreSQL returns the rows it actually removed and the
transaction emits their individual audit entries after a confirmed commit. [Command samples](samples/metaserver/604131e-reclaim-commands.csv)

We also ran `EXPLAIN (ANALYZE, BUFFERS)` against one million catalog rows. PostgreSQL used
`ms_records_pkey` for both 15-key and 128-key deletes with either a forced generic or a forced
custom plan. Each query matched precisely the requested keys. [Query plan samples](samples/metaserver/604131e-reclaim-key-plans.csv)

### Full writer and live disk checks

At 800 offered arrivals/s, 64 concurrent clients shared a run of 4,096 full Blob lifecycles.
The RS advertised 100 nodes with 16 disks per node. Baseline throughput was 798.08–798.17 Blobs/s
and the candidate delivered 797.93–798.00. Full writer Close RPC p99 was 14.89–15.34 ms on the
baseline and 15.07–16.79 ms on the candidate. The candidate still had 385,621–389,486 outstanding
Seals at the final Close.
[Verified writer measurements](samples/metaserver/604131e-reclaim-full-writers.csv)

A separate three-replica test ran the SDK, RS, MS and three real CS processes with independent 64 MiB
SPDK AIO backing images. Six 128 KiB Groups consumed 18 MiB of allocated space across the three
Blobstores. Truncating to two Groups and immediately appending distinct data at the reused offset
left three live Groups and 9 MiB allocated. Independent readers verified every byte of the retained
prefix and replacement after cleanup. Deleting the Blob restored all three pools to their original
63 MiB free per disk, with zero logical bytes, zero allocated data bytes and no pending reclamation.
These figures describe reusable Blobstore clusters. The AIO backing images keep their configured
length. [Per-disk observations](samples/metaserver/604131e-reclaim-spdk-space.csv)

### Combined writer and reclamation workload

The mixed test paced 800 full writer lifecycles/s and released eight older, fully sealed Blobs/s
on the same MS. Every writer published sixteen Groups. The driver checked its acknowledged EOF
and the MS-confirmed Seal count. Independently it checked the released Group state, Delete queue
and the set of UIDs observed at the simulated disks. The MS used its production 30-second
initial claim lease. Each explicit `Busy` on DeleteBlob or TruncateBlob was retried with the
original operation ID within the call budget and counted in the sample.

| Release overlapping 1,600 full writers | Baseline → final writers/s | Baseline → final Close RPC p99 | Baseline → final time to retire 256 Groups | Baseline → final time to confirm 2,048 Deletes |
|---|---:|---:|---:|---:|
| Delete 16 Blobs | 794.45 → 795.11 | 17.89 → 15.63 ms | 80.60 → 2.08 s | 80.60 → 7.59 s |
| Truncate 16 Blobs | 795.37 → 792.85 | 14.48 → 15.21 ms | 64.52 → 2.11 s | 64.71 → 7.60 s |

Each row used one fresh database per revision and confirmed all 204,800 writer Seals. Three
explicit serialization retries were needed for Delete on the candidate. Final throughput for
Deletes was about 270 confirmations/s from the start of writer arrivals through the last removal.
The physical worker shares its claim and completion capacity with Seals. The larger removal-only
burst with short Closes reached 1,469–1,523 confirmations/s.
[Combined workload samples](samples/metaserver/604131e-reclaim-mixed-writers.csv)

A longer candidate run offered 6,400 full writers over eight seconds and deleted 64 older Blobs.
It delivered 798.59 writers/s, 14.24 ms Close p99 and 819,200 confirmed writer Seals. The catalog
retired 1,024 Groups in 7.99 s (128.22 Groups/s). The 8,192 physical Deletes took 26.98 s from
the start of arrivals (303.68/s), including about 19 s after the writer window. At the 1%
removal assumption, the catalog kept pace with the 128 Groups/s input while physical confirmation
fell short of 1,024 Deletes/s. This finite, simulated-disk run leaves sustained full-rate operation
unqualified. [Longer combined sample](samples/metaserver/604131e-reclaim-mixed-writers.csv)

To repeat the queue experiment, run the following against the release build with the PostgreSQL
benchmark dependencies. Select `reclaim-suffix` for a tail cut or set `--reclaim-blobs 32` for the
larger backlog. The claim lease is a benchmark option and can be set to the production default of
30,000 ms. To reproduce the mixed run add `--reclaim-full-writers` and set `--storage-nodes 100`,
`--clients 64`, `--blobs 1600`, `--reclaim-blobs 16`, `--arrival-blobs-per-second 800` and
`--reclaim-lease-ms 30000`. [Benchmark driver](../../tests/benchmarks/metaserver_node_postgres.py)

```sh
python3 tests/benchmarks/metaserver_node_postgres.py --build "$BUILD" --output "$OUT" \
  --workload reclaim-prefix --clients 16 --blobs 400 --storage-nodes 8 --groups-per-blob 16 \
  --group-window 16 --expected-mib 4096 --stripe-kib 512 --physical-max-inflight 128 \
  --physical-claim-workers 4 --disk-delay-us 1500 --rpc-workers 24 --ms-pool-size 24 \
  --arrival-blobs-per-second 200 --pg-shared-buffers-mib 512 --pg-max-wal-mib 1024 \
  --reclaim-blobs 4 --reclaim-lease-ms 2000 --rounds 2
```

<a id="reclaim-and-writer-replay"></a>

## fcb8aa5 — space reclamation and writer replay costs

On December 2, 2026 we checked three MS paths on `main` with Clang 16, libc++ and PostgreSQL
15.19. Each fixture used a fresh database on tmpfs with fsync and synchronous commit. The 100-node
model publishes 800 fresh 4 GiB Blobs/s, each with sixteen 256 MiB EC_UAW 4+2 Groups. The retirement
rate is an independent input. For example, deleting one full Blob for every hundred created requires
retiring 128 Groups/s.

### Time between retirement batches

We closed four full Blobs and confirmed all 512 physical Seals. In one catalog we deleted all
four Blobs. In another we truncated each Blob to zero. We called the production `Maintain(16)` and
counted committed work between turns. The driver omitted the daemon's one-second sleep to separate
the scheduling limit from SQL service time. In each case we then claimed and confirmed exactly 512
distinct physical Delete tickets with the expected local UIDs. The CS replies were simulated.

| Operation | Source queue | Groups retired | Turns to empty queue | Sum of time inside Maintain |
|---|---|---:|---:|---:|
| Delete four closed Blobs | Reclaim, one prefix marker per Blob | 64 | 20 | 163 ms |
| Truncate four closed Blobs to zero | Detached, one marker per Group | 64 | 16 | 175 ms |

The daemon waits a second between catalog turns. Each turn may expand four prefix Groups and
four detached Groups independently. In the prefix run, every fifth turn removed an exhausted
marker and produced zero tickets. For a stream of these 16-Group Deletes this gives at most
3.2 Groups/s on one MS before SQL time. The suffix queue has a separate ceiling of 4 Groups/s.
These limits apply to issuing physical work. Disk space becomes available later, after the CS performs
the deletion. A bounded extra turn when work remains can reuse idle time while giving Session expiry
and foreground transactions their own budgets. [Per-turn queue counts](samples/metaserver/fcb8aa5-reclaim-turns.csv) · [Catalog cadence](../../src/metaserver/metaserver.cc) · [Prefix and detached work](../../src/metaserver/resize.cc)

### SQL round trips paid per record

Two independent catalogs ran the same service calls with a single caller, warm ID ranges, test
placement and controlled CS receipts. The counts include observed libpq sends for transaction
control, prepares and pool reset. Both runs returned the expected Blob EOF and confirmed the
healthy Delete tickets in the ordinary lifecycle cases.

| Operation | PostgreSQL sends | Committed transactions |
|---|---:|---:|
| Close after using 1 / 8 / 16 of 16 private Groups | 32 / 25 / 17 | 1 each |
| Truncate 1 / 16 / 256 sealed Groups to zero | 16 / 31 / 276 | 1 each |
| Report 32 successful physical Delete receipts | 352 | 32 |
| CreateBlob / first OpenWrite with 16 grants | 1 / 22 | 1 autocommit / 2 |
| Cold OpenRead over 16 / 256 Groups | 8 / 10 | 1 each |

A short Close deletes each undispatched grant individually. Suffix truncation deletes each old
mapping individually in the foreground transaction so another writer can immediately reuse the
offset. Both are candidates for deleting exact keys in bounded sets while retaining the post-commit
per-key audit. A dispatched or uncertain Create still needs physical reconciliation. Physical
Delete receipts have a different cost. Each slot runs its own transaction even when a caller passes
32 proofs to `ReportResults`. For healthy retired Groups, a batch can validate generation, decision,
binding and absence per slot and publish the accepted subset together. Stale or failed siblings
must preserve their individual outcomes. [Current command counts](samples/metaserver/fcb8aa5-nonseal-command-counts.csv) · [Grant retirement](../../src/metaserver/private_groups.cc) · [Receipt dispatch](../../src/metaserver/unit_receipts.cc)

### Long-lived OpenWrite replay records

A separate loopback run created, opened and closed 256 full Blobs through MS and verified 4,096
Groups and 32,768 durable slots. RS held 100 nodes and 1,600 disks. Both node and disk IDs were
32 hexadecimal characters. We repeated the workload with sequential IDs and with deterministic
pseudorandom IDs of the same length. Both runs kept all four completed mutation decisions per
Blob and one setup-only CreateBlob. Each first OpenWrite returned sixteen complete placement plans.
The durable operation value contains the original reply so another MS can replay it after the writer
closes or the current routing changes.

| ID distribution | Encoded OpenWrite decision | PG default stored value | PG LZ4 stored value | Offline Zstd level 1 stored value |
|---|---:|---:|---:|---:|
| Sequential | 15.95 KiB | 2.81 KiB | 3.59 KiB | 1.69 KiB |
| Pseudorandom | 15.95 KiB | 9.64 KiB | 9.21 KiB | 5.08 KiB |

Values are means of 256 actual encoded decisions for each ID distribution. We reinserted all
values into temporary PG columns and used `pg_column_size`. The default and LZ4 columns used
PostgreSQL's native compression. The offline candidate compressed the existing bytes with Zstd
1.5.4 level 1 and added a five-byte version and length header. We verified every decompressed
value byte-for-byte. On pseudorandom IDs, compression and decompression took approximately 60
and 20 microseconds per value in a single-threaded lab loop including wrapper and buffer copies.

At 800 new writers/s sustained for 24 hours, the pseudorandom sample projects **635 GiB/day**
in OpenWrite values with the default PG storage, or **335 GiB/day** with the offline candidate.
These estimates exclude keys, tuple and TOAST overhead, index pages, WAL and replicas. They measure
value size. Throughput, end-to-end OpenWrite p99 and total database space still need a matched trial.
Keeping replay indefinitely also grows the number of operations regardless of encoding. Changing its
retention requires a separate replay contract across SDK retries, MS restart and failover.
[Inventory by mutation](samples/metaserver/fcb8aa5-replay-values.csv) · [Compression trials](samples/metaserver/fcb8aa5-replay-codecs.csv) · [Persisted replay result](../../src/metaserver/service.cc)

<a id="physical-seal-bottleneck"></a>

## d4e831a — what limits physical Seal confirmation on one MS

On December 2, 2026, one MS on schema 29 ran against PostgreSQL 15.19 on a 16-core,
32-vCPU Xeon Platinum 8582C host. PGDATA and WAL were on tmpfs, with fsync, synchronous commit
and full-page writes enabled, 512 MiB of shared buffers and a 1 GiB WAL target. RS registered
100 storage nodes with 16 disks each. Sixty-four clients used real MS RPCs. A CS test client
validated the requested identities and lengths and supplied physical Seal replies at the selected
delay. The measurements cover metadata coordination. Real disk Seal latency, network variability
and persistent WAL storage require separate deployment tests.

Each end-to-end trial offered 800 new 4 GiB Blobs/s for 16,384 Blobs after 16 warmups. A full
EC_UAW 4+2 Blob contained 16 Groups of 256 MiB and needed eight physical Seals per Group,
including its two redo slots. The 100-node sizing model therefore requires 102,400 **committed**
Seal receipts/s. The benchmark checked the published EOF, all 262,144 Groups and all 2,097,152
durable slot bits in every completed trial. It used 24 foreground RPC workers, 24 foreground PG
connections and four physical claim coordinators. The same host ran all measured components.

### End-to-end controls on the merged code

| Simulated CS delay | Total RPC depth | Seals/s during foreground | Seals/s draining backlog | Pending at last Close | Slots per CS request | Slots per MS report | Close p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1.5 ms | 128 | 31,388 | 29,490 | 1,453,890 | 1.081 | 121.7 | 13.59 ms |
| 1.5 ms | 256 | 42,899 | 37,124 | 1,217,935 | 1.082 | 230.9 | 14.46 ms |
| 0 ms | 128 | 51,739 | 39,621 | 1,036,599 | 1.083 | 225.9 | 14.84 ms |
| 0 ms | 256 | 54,038 | 43,581 | 989,590 | 1.082 | 229.1 | 15.39 ms |

Foreground rates count only evidence committed by the last Close. All four runs admitted about
799.5 Blobs/s for 20.5 s and accumulated a backlog. At 1.5 ms, changing only RPC depth raised
the foreground confirmation rate by 36.7%. Removing the delay at depth 128 raised it by 64.8%.
At that depth the drain averaged 59.4 lanes inside the CS call, 1.57 coordinators inside claim
and 1.79 reporters inside report. These counts are overlapping stage times divided by wall time.
PG used 12.46 cores during foreground and 2.65 during drain. The measurements identify sensitivity
to dispatch and concurrency before the host runs out of PG CPU. [Matched trial rates, CPU and stage occupancy](samples/metaserver/d4e831a-seal-mixed.csv)

The two batching boundaries matter. MS groups eligible first-generation Seals for one disk
within a claim page of up to 256 tickets. With 1,600 disks, roughly 1.94 million physical requests
carried 2.10 million slots. Independently, each coordinator collects replies from many disks
and hands one page to its SQL writer. One SQL report can therefore commit over a hundred replies
even when almost every CS request carries one slot. [Disk packet selection](../../src/metaserver/background/work_claim.cc) · [Coordinator and SQL handoff](../../src/metaserver/background/physical_worker.cc)

### Does sending receipts sooner help?

A diagnostic build changed only the receipt interval and added timestamps. The depth was 128
and the simulated CS delay was 1.5 ms throughout. Each pair of timestamps starts when a lane
publishes a completed reply. The submit boundary is the coordinator calling the SQL writer.
The handoff column measures the next wait for the prior asynchronous writer, weighted per slot
over the entire run. Warmup contributes 2,048 slots to these timings and is excluded from
throughput and committed transaction counts.

| Receipt interval | Successful receipt transactions | Slots per transaction | Mean reply to submit | Mean async handoff wait | Seals/s during foreground | Seals/s draining backlog |
|---|---:|---:|---:|---:|---:|---:|
| 10 ms, two controls | 17,290–17,298 | 121.2–121.3 | 9.07–9.13 ms | 0.26–0.40 ms | 32,259–32,532 | 29,571–31,023 |
| 0 ms | 80,208 | 26.1 | 2.02 ms | 2.67 ms | 25,579 | 23,592 |
| 40 ms | 12,920 | 162.3 | 18.51 ms | 1.97 ms | 22,344 | 18,647 |

The 10 ms test also submits when the current wave finishes or the buffer reaches 256. Immediate
submission cut the time spent holding ready replies but issued 4.6 times as many receipt
transactions. At 40 ms, 4,324 of 8,612 flushes exceeded the asynchronous writer's 256-slot limit.
The coordinator drained the prior writer and committed those pages synchronously, reducing RPC
occupancy to 37.3 lanes during drain. The async handoff column excludes that synchronous service
time. The default interval had zero synchronous fallbacks in both runs. Retain the current
timer based on these observations. [Handoff counters](samples/metaserver/d4e831a-seal-handoff.csv) · [Bounded SQL writer](../../src/metaserver/background/physical_receipt_writer.h)

### PostgreSQL with independent, ready receipt pages

The isolated probe used the merged `Service::ClaimWork` and `Service::ReportResults` implementations.
It closed 256 Blobs, claimed all 32,768 fresh tickets, sorted valid CS proofs by Group and slot,
and timed the first committed receipt for every slot. Claim and receipt ran in separate phases.
All receipts updated disjoint, complete Groups. Readback verified every terminal ticket's owner,
generation and UID, all eight donor bits, Group source revision 9 and an empty Ready queue.
Each row below is the mean of two fresh-catalog trials. Pinning kept the MS on the same eight
physical cores for the PG affinity comparison.

| Slots per receipt transaction | Concurrent submitters | PG physical cores available | Receipt slots/s | PG cores used |
|---:|---:|---:|---:|---:|
| 32 | 4 | 8 | 38,343 | 2.27 |
| 128 | 4 | 8 | 26,532 | 3.43 |
| 256 | 4 | 8 | 44,930 | 3.36 |
| 256 | 8 | 8 | 85,483 | 6.76 |
| 256 | 8 | 2 | 27,187 | 1.97 |

With the batch fixed at 256 and eight SQL connections available, doubling active submitters
nearly doubled receipt throughput. Restricting only PG to two cores reduced the eight-submitter
rate by 68%. Batch size alone was a poor predictor across these plans and catalog sizes.
The isolated rate excludes concurrent claims, Blob publication, scheduling and physical RPCs.
[Per-phase measurements and CPU affinity](samples/metaserver/d4e831a-seal-isolated.csv) · [Receipt validation and donor publication](../../src/metaserver/unit_receipts.cc)

A larger isolated catalog contained 512 Blobs and 65,536 first-time receipts. With 16 physical
SQL connections, 256-slot pages, twelve physical PG cores and four separate MS cores, the two-run
means were 60,252, 88,003 and 90,198 receipt slots/s at eight, twelve and sixteen submitters.
PG consumed 7.14, 10.59 and 10.95 cores respectively. Raising submitters from twelve to sixteen
bought 2.5%. This shows a PG-side limit for that catalog and CPU allocation once fed enough work.
Compare submitter counts within each catalog size. Even the largest isolated result leaves
the 102,400/s target unverified before adding the cost of claims and foreground publication.

### Database execution during backlog drain

A separate run at 1.5 ms and depth 128 enabled `pg_stat_statements` and sampled the database at
the last Close and at physical drain. It confirmed 32,098 slots/s during foreground. During drain,
granting the owner and generation took **32.9%** of the summed PG statement execution time, marking
physical tickets complete took **22.4%**, locking the exact receipt tickets **15.6%**, and bulk
writing catalog records **12.6%**. These are database statement shares across concurrent sessions.
They exclude client scheduling and planning and cannot be added to the RPC wall time.
[Execution time, buffer activity and WAL by statement family](samples/metaserver/d4e831a-seal-pg-statements.csv) · [Physical ticket queries and updates](../../src/metaserver/sql/physical_tasks.cc)

For the next end-to-end comparison, group already-eligible work for the same disk across a bounded
set of committed claim pages. Dispatch the first available packet immediately. Preserve Group
ownership, claim generation, per-disk admission and the foreground budget. Compare at fixed depth
and CS latency, measuring slots per physical packet, durable receipts/s, oldest ticket and Close
p99. If larger packets expose a catalog limit, measure the grant and completion statements against
the same Group distribution before changing indexes or adding SQL writers.

To reproduce the four mainline controls, build `metaserver_node_bench` and `kytestore_rootserver`
with Clang and libc++. Vary `--disk-delay-us` between 0 and 1500 and `--physical-max-inflight`
between 128 and 256. Use a new output file for each run.

```sh
python3 tests/benchmarks/metaserver_node_postgres.py --build build --output seal.csv \
  --workload mixed --clients 64 --blobs 16384 --warmup-blobs 16 --arrival-blobs-per-second 800 \
  --storage-nodes 100 --groups-per-blob 16 --group-window 16 --stripe-kib 512 \
  --physical-claim-workers 4 --physical-max-inflight 128 --disk-delay-us 1500 \
  --rpc-workers 24 --ms-pool-size 24 --pg-shared-buffers-mib 512 --pg-max-wal-mib 1024 --rounds 1
```

<a id="closed-session-turnover"></a>

## Closed writer Session turnover and the 100-node Seal budget

On December 2, 2026 we tested main at `607eb5c`, batched Session collection at `4956f62` and the
final key-driven PostgreSQL plan at `a60cc7b` on the same 32-vCPU host. Each full
16-disk node at 3 GiB/s of physical writes per SSD supplies 32 GiB/s of user data with full EC_UAW
4+2 stripes. A 4 GiB Blob uses sixteen 256 MiB Groups. Each Group needs six data/parity Seals and two
redo Seals. The redo slots contribute to the Seal count even for the full-stripe workload. At 100 nodes
the control plane must admit **800 fresh writers/s**, publish **12,800 Groups/s** and durably confirm
**102,400 physical Seals/s** while both maintenance queues remain bounded. Partial stripes, shorter
Blobs or a different per-disk write rate change this budget.

### Mixed foreground and background traffic

One MS served 64 clients with 24 foreground RPC workers and 24 foreground PostgreSQL connections.
PostgreSQL 15.19 used a fresh catalog on tmpfs, 512 MiB of shared buffers, synchronous commits and
fsync. The benchmark registered 100 storage nodes with 16 disk identities each. A simulated CS added
1.5 ms per packet. Four physical claim workers shared a depth of 128. Each run warmed 16 Blobs and
then created and closed 16,384 more. The driver checked the published EOFs, all 262,144 Group
mappings and 2,097,152 durable Seal results. The candidate runs also checked that Session bodies
and both maintenance queues eventually reached zero. User data and physical SSD bandwidth were
represented by the Group evidence. [Mixed workload and full-map checks](../../tests/benchmarks/metaserver_node_bench.cc)

| Revision | Offered Blobs/s | Admitted Blobs/s | Close p99 | Seals/s during writers | Pending Seals at last Close | Seal drain |
|---|---:|---:|---:|---:|---:|---:|
| Main `607eb5c` | 800 | 799.52 | 12.91 ms | 32,581 | 1,429,422 | 45.76 s |
| Intermediate `4956f62` | 800 | 799.51 | 14.15 ms | 31,522 | 1,451,099 | 47.36 s |
| Final `a60cc7b`, trial 1 | 800 | 799.49 | 13.83 ms | 31,587 | 1,449,753 | 46.17 s |
| Final `a60cc7b`, trial 2 | 800 | 799.49 | 13.55 ms | 32,025 | 1,440,774 | 46.14 s |
| Final `a60cc7b` | 192 | 191.98 | 11.71 ms | 24,472 | 8,595 | 1.79 s |

The Seal rate during writers is the number of durable confirmations at the last Close divided by
the foreground duration. At 800 arrivals/s that interval was 20.50 s. Reaching the target would require
**3.20–3.24 times** the final trials' observed concurrent Seal rate. At the 24-node equivalent load the
foreground ran for 85.35 s and the remaining Seals drained in 1.79 s. The high-rate trials correspond
to 30.8–31.3 full nodes for the Seal stage alone. A production sizing decision also requires stable queue
age with sustained traffic, a persistent primary and a measured CS network latency distribution.
The high-rate trials saw Close p99 increase by 0.64–0.93 ms and concurrent Seal throughput decrease
by 1.7–3.0% versus the single baseline. Each row is one finite trial. [Measured rates, queue sizes and CPU](samples/metaserver/a60cc7b-session-and-seal-capacity.csv)

At 800 arrivals/s the baseline still had 14,752 expiry entries and 1,632 GC entries at the end
of verification. The intermediate version's oldest sampled eligible GC ticket reached 78.2 s,
and the MS logged GC transaction deadlines. In the two final high-rate trials the oldest sampled
eligible ticket reached 58.7 s and 0.69 s. Neither trial logged a GC transaction deadline. The
second reported a transient pool wait and retried. At 192 arrivals/s the sampled age reached 56.7 s.
An empty due page after collecting the warmup Sessions can put the worker to sleep for its configured
60 s idle interval. After Group verification the high-rate trials needed 30.13 s and 0.02 s to confirm
that every Session body and both queues had drained. The moderate trial needed 25.13 s. Those waits are
outside the foreground and physical drain times. [Sampled times and due counts](samples/metaserver/a60cc7b-mixed-session-queues.csv)

Across the first final high-rate run, including drain, the worker sent 1,939,999 packets for
2,097,152 slots, averaging 1.081 slots per packet. Only 14.6% of slots traveled in a multi-slot packet.
PostgreSQL used 12.50 cores and the
MS used 2.26 cores during the foreground interval. A fully occupied depth of 128 with exactly 1.5 ms
per packet would need at least 1.20 slots per packet to reach 102,400/s, even before paying claim,
scheduling and receipt costs. The next experiment should measure packet formation and durable receipt
processing separately at matched offered rates. [Physical executor](../../src/metaserver/background/physical_executor.cc)

### Cost and safety of Session collection

A final owner Close transfers the existing Session deadline into the GC queue in the same transaction.
PostgreSQL performs the Session update, expiry removal and ticket insert in one DML statement. The
collector takes up to 256 due entries from `ms_task_gc_due`. Sessions and their owner ranges use the
catalog primary key. Once the collector locks the exact body and ticket it removes both together.
The test measured one transaction and nine libpq sends, including connection reset, for both two and
256 eligible Sessions. The change reuses schema 29 and its existing indexes. [SQL and ownership checks](../../src/metaserver/sql/session_gc.cc) · [PostgreSQL regressions](../../tests/ut/postgres_session_gc_test.cc)

A second trial of `4956f62` exposed a plan change before the first automatic catalog analysis.
PostgreSQL estimated one GC ticket for the namespace and kind. The catalog contained 16,400, so it
scanned those tickets before matching the 256 input IDs. The resulting GC transaction repeatedly
exceeded its 1.5 s budget. At `a60cc7b` each selected Session drives an exact ticket and record
lookup. The primary-key range lookup stops at the first Blob owner. Both deletes take only the
locked tuple IDs. A unit test creates two disposable tables with 16,384 unrelated rows each and
checks the number of tuples visited inside the transaction. It reproduced the excessive reads on
the earlier revision and passes on the final query. [PostgreSQL regression](../../tests/ut/postgres_session_gc_test.cc)

With current catalog statistics, a probe populated one million unrelated operation-shaped records,
80,000 Session records and 80,000 tickets. Discovering 256 due rows took 0.180 ms. Validating and
removing them took 3.034 ms, compared with 3.335 ms for the preceding query. Each timing covers one
warm plan and excludes transport, commit and audit emission. [Final PostgreSQL plan](samples/metaserver/a60cc7b-session-gc-plan.txt) · [Earlier plan](samples/metaserver/4956f62-session-gc-plan.txt)

The Session-only driver used 32 clients and standalone RS and MS processes with real RPC and PostgreSQL
on tmpfs with 32 MiB shared buffers. Each client created and explicitly closed a fresh Session.
The driver checked uniqueness of every granted ID. The two short runs used the same 4 s lease and
2 s idle GC period so the comparison includes several collection cycles.

| Revision | Sessions and lease | Session lifecycles/s | CloseSession p99 | Durable Session bodies at final check | Time from start to final check |
|---|---|---:|---:|---:|---:|
| Main `607eb5c` | 32,000, 4 s | 799.958 | 4.39 ms | 31,360 | 44.85 s |
| Candidate `a60cc7b` | 32,000, 4 s | 799.939 | 3.99 ms | 0 | 44.45 s |
| Candidate `a60cc7b` | 192,000, 60 s | 799.992 | 4.15 ms | 0 | 300.81 s |

The last run used the default 60 s lease and 60 s idle collection interval. It admitted writers for
240 s. The scheduled CreateSession-to-CloseSession p99 was 6.70 ms, including client scheduling.
About 48,000 retained Sessions correspond to one minute of grants at 800/s. The oldest sampled
**eligible** ticket peaked at 0.655 s (527 tickets). From 90 s to the last writer, no sample exceeded
42 eligible tickets or 53 ms in age. Both queues and the Session bodies reached zero about one lease
after admissions ended. [Trial summaries](samples/metaserver/a60cc7b-session-turnover.csv) · [Queue samples](samples/metaserver/a60cc7b-session-queues.csv)

The standard PostgreSQL tests cover a competing first collector, an owner attaching while the last
handle closes, a late renewal, duplicate requests across MS instances, a lost commit response,
unsigned Session IDs and a suppressed ticket delete. They verify that a failed removal preserves
both the record and the ticket. [Session and collector tests](../../tests/ut/postgres_session_gc_test.cc) · [Shared-owner race](../../tests/ut/postgres_metastore_test.cc) · [Expiry tests](../../tests/ut/metadata_gc_test.cc)

To repeat the mixed and Session-only measurements, set `BUILD` to a Release build containing
`metaserver_node_bench` and the server executables. Each command creates a disposable PostgreSQL
catalog. Choose new output filenames for each trial.

```sh
python3 tests/benchmarks/metaserver_node_postgres.py --build "$BUILD" --workload mixed \
  --storage-nodes 100 --clients 64 --blobs 16384 --warmup-blobs 16 --arrival-blobs-per-second 800 \
  --rpc-workers 24 --ms-pool-size 24 --physical-claim-workers 4 --physical-max-inflight 128 \
  --disk-delay-us 1500 --groups-per-blob 16 --group-window 16 --stripe-kib 512 \
  --pg-shared-buffers-mib 512 --pg-max-wal-mib 1024 --rounds 1 --verify-session-gc --output mixed.csv
python3 tests/ut/with_postgres.py python3 tests/benchmarks/metaserver_session_postgres.py \
  --server-build "$BUILD" --driver "$BUILD/metaserver_node_bench" --count 192000 --rate 800 \
  --lease-ms 60000 --gc-interval 60 --sample-seconds 3 --require-drain --output sessions.csv
```

<a id="single-ms-disk-budget"></a>

## Single-MS disk throughput and Session maintenance budget

On December 2, 2026, the Group-based Seal scheduler was merged into main at `df41a9d`.
The following calculation uses 64 MiB physical Chunks, 4 GiB Blobs, full EC_UAW 4+2 stripes
and one fresh writer Session per Blob. Four data and two parity slots write 384 MiB per Group.
All eight slots, including the two redo slots, need Seal decisions. A 3 GiB/s physical SSD
therefore generates 64 Seals/s and 0.5 writer Sessions/s when fully utilized. The sizing model
assumes 512 KiB user writes aligned to a 512 KiB stripe. The benchmark supplies the corresponding
Group evidence to MS. The number of online disks alone gives neither request rate.

| Assumed average physical write rate per disk | Required Seals/s per disk | New writer Sessions/s per disk | Disks at the nominal 16 Session expiry entries/s limit |
|---:|---:|---:|---:|
| 0.5 GiB/s | 10.67 | 0.0833 | 192 |
| 1 GiB/s | 21.33 | 0.1667 | 96 |
| 2 GiB/s | 42.67 | 0.3333 | 48 |
| 3 GiB/s | 64 | 0.5 | 32 |

The earlier four-claimant bursts committed 46,602–48,777 physical Seals/s with zero added CS delay
and 26,454/s in a shorter burst with a 1.5 ms CS delay. At 3 GiB/s those rates correspond to
728–762 and 413 disks, respectively, for the Seal stage alone. They were observed at an offered
800 Blobs/s. Both configurations accumulated a physical backlog at that rate. PostgreSQL and
loopback RPC were real. The benchmark simulated 1,600 registered disk endpoints and placed PGDATA
and WAL on tmpfs with synchronous commits and fsync enabled.
[Matched trials and environment](#group-seal-claim-workers)

The SDK opens a Session for each write handle. The final owner Close requeues Session expiry as
immediately eligible. A catalog turn takes up to 16 entries, then sleeps one second. At 800
independent handles/s, at least 784 more entries/s arrive than that one worker can retire.
At 3 GiB/s a full 16-disk host adds eight new Sessions/s. Two such hosts already demand the
worker's nominal upper bound. Shared Sessions, a different Blob size or a different write duty
cycle change this calculation. Large numbers of idle or predominantly reading disks may generate
very little of this load.
[SDK writer Sessions](../../src/sdk/blob_sessions.cc) · [Final owner Close](../../src/metaserver/lifecycle.cc) · [Catalog turn](../../src/metaserver/metaserver.cc) · [Expiry index](../../src/metaserver/lease_closer.cc)

### Paced runs after the merge

The same 32-vCPU VM used PostgreSQL 15.19, 24 foreground RPC workers, 24 foreground PG connections,
64 clients, four physical SQL claimants, and a total physical depth of 128. The simulated CS
added 1.5 ms per physical packet. Each run opened a fresh catalog, warmed 16 Blobs, then checked
every published Group, EOF and physical receipt. An observer sampled only the catalog maintenance
and GC tables every ten seconds using PostgreSQL time. In this fresh-writer workload the catalog
maintenance rows belong to writer Sessions. For GC, a queued row may still have a future deadline.

| Offered fresh Blobs/s | Equivalent 3 GiB/s disks | Foreground (s) | Close p99 (ms) | Seals/s during foreground | Seals pending at last Close | Physical drain (s) | Due Session queue growth (entries/s) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 14 | 28 | 127.96 | 14.32 | 1,791 | 256 | 0.10 | −0.04 |
| 128 | 256 | 128.01 | 12.50 | 16,315 | 8,617 | 0.88 | +112.2 |
| 320 | 640 | 51.21 | 11.04 | 34,521 | 329,281 | 13.89 | +304.0 |

The three runs verified 4,423,680 physical receipts. Queue growth uses the samples at about
10 and 120 seconds from the start of trial setup in the two longer runs, and at 10 and
50 seconds in the shorter run. At 14 Blobs/s there were zero catalog
maintenance rows after verification. There were still 1,283 GC rows, which include future
eligibility dates. At 128/s the 120-second sample saw a 102.45-second-old eligible Session,
and 13,824 catalog maintenance rows remained after verification. At 320/s the process retired
about 16 eligible Sessions/s while the physical Seal queue also grew. All three runs finished
their physical work. A longer run with persistent PG is needed to qualify steady-state GC,
vacuum, disk latency, cold reads and repair under the same foreground SLO.
[Per-run counts and latency](samples/metaserver/df41a9d-disk-budget.csv) · [Catalog and GC time series](samples/metaserver/df41a9d-session-queue-samples.csv)

For the fresh 4 GiB workload, 28 disk equivalents is a measured starting point for a deployment
test. The current per-MS Session expiry budget gives a theoretical ceiling of 32 disk equivalents
for bounded maintenance queues, or 64 GiB/s of logical writes. The physical Seal stage alone
processed about 539 disk equivalents while the 640-disk load was active. A deployment that keeps
handles open longer should use its measured Session-close rate to reevaluate which queue limits it.

To reproduce, use the [100-node benchmark command](#hundred-storage-nodes), add
`--physical-claim-workers=4 --disk-delay-us=1500` and set the offered rate and Blob count
from the per-run CSV (1,792, 16,384 and 16,384 Blobs respectively). To qualify an online
deployment, sweep rates using its actual PG storage, network
and workload. Reserve the site's failover margin below the last rate that meets foreground SLOs
and keeps the oldest eligible task age bounded across multiple lease and GC cycles.
[Scheduler settings and an indexed queue-age query](../publish/metaserver.md#sizing-a-single-ms)

<a id="group-seal-claim-workers"></a>

## Concurrent Group Seal claims on 100 storage nodes

On December 2, 2026, main at `af53899` and candidate `5ecd3ae` ran the same EC_UAW 4+2
workload on one 32-vCPU Xeon Platinum 8582C VM, using Clang 16, libc++, and PostgreSQL 15.19
with PGDATA and WAL on tmpfs. Each fresh primary used fsync, synchronous commit, 512 MiB of
shared buffers and a 1 GiB WAL target. The RS registered 100 nodes with 16 disks each. Clients
sent real loopback RPCs to the MS. The CS dependency returned a per-slot proof after the configured
delay. Every completed run checked the published Blob EOF, all Groups and every durable slot.
A separate SPDK AIO case suspended and resumed a real CS.

At 800 new 4 GiB Blobs/s, 16 Groups per Blob and eight physical slots per Group, the target is
102,400 durable Seals/s. The foreground interval runs through the last Close. Its Seal rate counts
only receipts already committed by that point. The whole-run rate includes the additional time
required to finish the physical backlog. The tests used 64 clients, 24 foreground RPC workers,
24 foreground PG connections and 128 physical RPC lanes per MS. Each claimant can overlap two PG
sessions. The candidate keeps one Photon I/O owner and two outstanding packets per target disk.
The [trial data](samples/metaserver/5ecd3ae-group-claim-workers.csv) include foreground and drain
CPU, WAL volume, last-Close backlog and final catalog maintenance counts.

### Matched high-load comparison

Each trial offered 800 Blobs/s for 8,192 Blobs, with zero simulated CS delay. The number after
the revision is the number of SQL claimants per MS.

| Trial | Foreground Blobs/s | Close p99 (ms) | Seals/s during foreground | Seals/s including drain | Pending at last Close | Drain (s) |
|---|---:|---:|---:|---:|---:|---:|
| Main, 1 | 799.05 | 11.53 | 16,927 | 21,992 | 875,008 | 37.43 |
| Main, 1, repeat | 799.21 | 12.06 | 17,267 | 21,297 | 871,552 | 38.98 |
| Candidate, 1 | 799.15 | 13.12 | 16,442 | 21,178 | 880,000 | 39.26 |
| Candidate, 2, fresh-database repeat | 799.09 | 13.64 | 30,387 | 34,991 | 737,000 | 19.71 |
| Candidate, 4 | 798.99 | 15.33 | 46,602 | 43,833 | 570,680 | 13.67 |
| Candidate, 4, repeat | 798.82 | 15.47 | 48,777 | 44,776 | 548,268 | 13.16 |
| Candidate, 8, fresh-database repeat | 799.05 | 16.88 | 31,947 | 32,376 | 720,991 | 22.13 |
| Candidate, 16 | 798.92 | 33.60 | 16,312 | 28,724 | 881,291 | 26.25 |

Four claimants sustained 43,833–44,776 Seals/s including drain, about twice the mainline rate.
During the foreground interval they committed 45.5–47.6% of the modeled 102,400 slots/s.
Close p99 increased from 11.53–12.06 ms to 15.33–15.47 ms. In the first matched pair,
trial-wide WAL grew from 3.18 to 3.67 GiB, including warmup, foreground work and catalog maintenance.
With the default single claimant the candidate also maintains the new partial index and measured
13.12 ms Close p99. The timings alone cannot isolate the cost of that index.

The change was accepted on main at `df41a9d` with one claimant as the startup default.
Four claimants gave the highest completion rate tested. Doubling the trial to 16,384 Blobs left
1,030,954 of 2,097,152 Seals pending at the last Close. This setting still needs more time to
complete each burst than the full-write model allows between bursts.

### Other offered rates and failures

The candidate rows used four claimants per MS.

| Trial | Foreground Blobs/s | Close p99 (ms) | Seals/s during foreground | Seals/s including drain | Pending at last Close | Drain (s) |
|---|---:|---:|---:|---:|---:|---:|
| Main, 96 Blobs/s, 2,048 Blobs | 95.98 | 12.86 | 12,273 | 12,226 | 256 | 0.10 |
| 96 Blobs/s, 2,048 Blobs | 95.96 | 13.12 | 12,246 | 12,179 | 760 | 0.18 |
| 256 Blobs/s, 8,192 Blobs | 255.94 | 11.61 | 32,370 | 31,531 | 12,388 | 1.25 |
| 800 Blobs/s, 16,384 Blobs | 799.43 | 14.86 | 52,018 | 39,801 | 1,030,954 | 32.19 |
| 800 Blobs/s, 4,096 Blobs, 1.5 ms/CS packet | 797.91 | 14.41 | 26,454 | 30,166 | 388,450 | 12.25 |
| Two MS, 256 Blobs/s, 4,096 Blobs, 1.5 ms/CS packet | 255.86 | 11.72 | 32,562 | 31,876 | 2,976 | 0.44 |

The first two- and eight-claimant trials stopped on a foreground `CreateBlob Busy/Conflict`.
Both configurations completed on fresh databases. Both mainline trials completed and also recorded
SQLSTATE 40001 during foreground work. The study does not establish which change caused the two
client-visible conflicts. The CSV records incomplete trials with empty throughput fields. The
PostgreSQL Create regression forces a serialization failure and checks that replay on another MS
yields one Blob and one name.

An earlier trial hashed individual Group IDs. Eight claimants completed 27,073 Seals/s at
16.99 ms Close p99. A separate four-claimant profiling run also stopped on CreateBlob Busy/Conflict.
In two 4,096-Blob diagnostic runs with 526,336 slots including warmup, the receipt ticket SELECT
used 3.76 million shared-buffer hits on main and 29.02 million with eight Group-bucket claimants.
Its cumulative execution time rose from 3.49 to 33.62 seconds across all sessions.
PostgreSQL used the Group-bucket index for due tasks and primary keys for receipt validation.
These measurements identify extra database work as concurrency increases. Establishing the
standalone PG throughput ceiling requires a separate test.

In the four-CS SPDK AIO test, one CS process was suspended. Two healthy Replica3 slots confirmed
in 144 ms. After resumption the remaining slot confirmed in 13 ms, and the client verified the
contents of all 4,096 bytes.

### Code boundaries and checks

```text
include/kyte/meta/group_claim_policy.h             GroupClaimPolicy defines the stable catalog bucket.
src/metaserver/background/
  work_claim.{h,cc}                               WorkClaimSweep rotates cursors. Service locks and grants tickets.
  physical_admission.{h,cc}                       PhysicalAdmission owns process-wide disk and pressure limits.
  physical_worker.cc                              PhysicalWorker assigns the shared Photon lanes and collects results.
  physical_receipt_writer.h                       PhysicalReceiptWriter commits one page while the next claim proceeds.
src/metaserver/sql/physical_tasks.cc               PhysicalTasks owns the PostgreSQL due index and task row encoding.
src/metaserver/unit_receipts.cc                    Service validates generation, disk binding, revision and EOF.
```

`GroupClaimPolicy` maps a Group to
`SplitMix64::Mix(group_id / 256) % 16`. Each coordinator rotates its buckets after a page and
retains the time ceiling and cursor of each finite sweep. A provisional disk permit travels with
the packet from planning to completion and is released on rollback, uncertain commit or shutdown.
A missing COMMIT response dispatches no packet. A peer can regrant after expiry, and only the
current generation can publish a new durable slot. The single-worker configuration retains the
global due-time scan. All configurations maintain the new partial index, including those running
one claimant. The logical-store fallback can scan a superset and advances over skipped rows.

The standard suite covers uneven assignments, shared disk permits, a failed grant COMMIT reply,
partial and late proofs, MS replacement with a different worker count, a stalled disk, and proof
replay. A two-connection PostgreSQL test holds the tickets for one bucket and requires an
independent transaction to lock the other bucket before the first transaction finishes.
All 72 unit cases and the five chaos
suites passed locally with Clang and libc++. The networked MS ran its production receipt validation
and stored the final maps and proofs in PostgreSQL.
[Claim and admission tests](../../tests/ut/metaserver_group_claim_test.cc) · [PostgreSQL lock and replay tests](../../tests/ut/postgres_metastore_test.cc)

Run the high-load trials with the command below for the baseline and add
`--physical-claim-workers=4` for the candidate. Set the worker count to reproduce each variant.
The real-CS test accepts `--scenario outage --physical-claim-workers 4` and paths to the build,
scratch directory and output directory.
[100-node benchmark command](#hundred-storage-nodes) · [SPDK AIO test driver](../../tests/benchmarks/metaserver_seal_aio.py)

<a id="hundred-storage-nodes"></a>

## One MS serving 100 storage nodes

The sizing model uses 100 hosts with sixteen 8 TiB SSDs each, a physical write budget of 3 GiB/s
per drive at a 512 KiB I/O size, 64 MiB physical Chunks, full 4 GiB Blobs and EC_UAW 4+2 with a
512 KiB stripe. A 256 MiB logical Group has four data, two parity and two redo slots. The full-stripe
budget assumes zero redo payload and includes the two empty redo Chunks in the physical Seal count.

| Demand at full write utilization | Per second |
|---|---:|
| Raw / user data bandwidth | 4,800 / 3,200 GiB |
| Fresh Blobs created, opened and closed | 800 each |
| Group records published | 12,800 |
| Physical Chunk Seals to confirm | 102,400 |

With one Session per writer and a grant of 16 Groups, the baseline makes 3,200 foreground RPCs/s
across CreateBlob, CreateSession, OpenWrite and CloseHandle. The SDK can use each of these 16 Groups
directly until publication. Additional Syncs, cold reader opens, lease renewals, partial Blobs and
reclamation change the demand. At 10% and 25% of the full write rate, Seal demand is 10,240 and
25,600 slots/s respectively. The installed capacity alone gives no required write rate.

### Measured foreground and maintenance capacity

A 32-vCPU Xeon Platinum 8582C VM hosted one production MS listener, one RS, loopback clients and
PostgreSQL 15.19. PGDATA and WAL were on tmpfs, with synchronous commits, fsync, 512 MiB of shared
buffers and a 1 GiB WAL target. RS registered all 1,600 simulated endpoints and the driver checked
the paginated directory before timing. Sixty-four clients ran through 24 MS RPC workers, 24
foreground PG connections and a physical RPC depth of 128. Each trial used a new catalog, warmed
16 Blobs and checked the published EOF, every Group and every durable physical slot. The CS
dependency returned simulated proofs. Loopback RPC, metadata transactions and workers ran real
code. Across six completed trials the driver verified 28,672 measured Blobs and 3,670,016 slots.
[Individual trials and CPU samples](samples/metaserver/5cb35e8-hundred-storage-nodes.csv)

| Offered Blobs/s | Blobs per trial × trials | Simulated CS delay | Foreground Blobs/s | Close p99 (ms) | Seal slots/s during foreground | Pending at last Close | Seconds to drain | Slots/s including drain |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 96 | 4,096 × 2 | 0 | 95.98 | 12.64–12.76 | 12,270–12,276 | 384–640 | 0.17–0.21 | 12,226–12,235 |
| 800 | 4,096 × 2 | 0 | 797.94–798.20 | 11.75–11.86 | 12,493–12,871 | 458,240–460,160 | 19.92–20.56 | 20,409–20,923 |
| 800 | 8,192 × 1 | 0 | 799.09 | 11.54 | 17,805 | 866,048 | 37.19 | 22,102 |
| 800 | 4,096 × 1 | 1.5 ms per packet | 797.92 | 11.81 | 12,443 | 460,416 | 21.05 | 20,024 |

Foreground Seal throughput counts durable receipts by the last foreground response and divides by
the same foreground interval. For the 8,192-Blob run, 182,528 of 1,048,576 receipts committed in
10.25 seconds. Keeping up with the modeled arrival rate requires 5.75 times that service rate. The
following 37.19 seconds had no new writers. During that drain PG used 1.53 logical cores and MS
used 0.38. The measured path overlaps one claim and one receipt page on two PG connections. The
experiment leaves headroom to test independent Groups concurrently. It does not establish the
maximum PG throughput. At 1,600 disks the simulated physical path averaged about 1.08 slots per
packet at the target rate. Keep real connection setup, disk-local batching and slow disks in the
next test. [Worker](../../src/metaserver/background/physical_worker.cc) · [SQL connection budgets](../../src/metaserver/sql/store.cc)

The lower offered rate kept the physical queue small for 42.7 seconds, while closed Sessions
accumulated separately. After physical verification, 3,200–3,296 catalog maintenance rows and
816–912 GC rows remained. These writer-only runs generate Session expiry and Session GC work. GC
rows may be waiting for their eligibility time. In the longer 800/s run, 7,168 catalog maintenance
rows remained after physical verification. Every normal last-owner Close reschedules its Session
expiry. A single MS examines at most 16 expiry entries per one-second maintenance turn. This
bound applies even after the physical Seal bottleneck is removed. A steady-state deployment gate
must track both queues across several lease intervals, with a populated catalog and persistent PG.
[Session close](../../src/metaserver/lifecycle.cc) · [Expiry processing](../../src/metaserver/lease_closer.cc) · [Maintenance loop](../../src/metaserver/metaserver.cc)

To reproduce the 8,192-Blob run, build the Release benchmark and run the following command on an
otherwise idle host with the PostgreSQL fixture available. Use `--blobs 4096` for the other rows,
then set the offered rate and `--disk-delay-us` from the table. The older 800/s pair predates
the two final catalog row gauges. The corresponding CSV cells are empty.

```sh
python3 tests/benchmarks/metaserver_node_postgres.py \
  --build build-release --output ms-100-nodes.csv --workload mixed \
  --storage-nodes 100 --ms-instances 1 --clients 64 --rpc-workers 24 --ms-pool-size 24 \
  --blobs 8192 --warmup-blobs 16 --groups-per-blob 16 --group-window 16 --stripe-kib 512 \
  --physical-max-inflight 128 --arrival-blobs-per-second 800 --pg-shared-buffers-mib 512 \
  --pg-max-wal-mib 1024 --rounds 1
```

### PostgreSQL sends by operation

Two independent fresh PostgreSQL 15.19 catalogs ran the production Service and SQL adapter from
`5cb35e8` with a single sequential caller. The fixture supplied placement and CS evidence. A
thread-local libpq counter recorded `PQsendQueryParams`, `PQsendPrepare` and `PQsendQueryPrepared`
around each service call. Counts include BEGIN, COMMIT, authority checks, observed prepares and pool
resets. A single autocommit statement can therefore have zero explicit COMMIT sends. Async ID refills
on a different thread are outside the count. Both runs warmed the ID allocators and verified EOF,
all claimed Seal and Delete receipts in the 1–16 Group lifecycle cases, and the returned EOF on
large truncations. [Per-call counts and transaction boundaries](samples/metaserver/5cb35e8-operation-commands.csv)

| Successful operation | Client sends | Catalog work that determines the count |
|---|---:|---|
| CreateBlob / LookupBlobId / list by name prefix | 1 / 2 / 6 | Create inserts the operation, Blob, name and alias in one autocommit command. Lookup includes a pool reset. List uses one ordered range query per page. |
| CreateSession / first OpenWrite with 16 grants | 11 / 22 | Session uses one transaction. Open uses a read snapshot and a guarded write transaction. Placement and ID allocation can wait outside the write transaction. |
| Refill with 16 new Groups | 26 | Two transactions stage the preceding receipts and grant the next window. A full 4 GiB Blob fits the initial grant. |
| Sync with 16 Groups / Close with 16 fully used grants | 16 / 19 | Each barrier commits once. Close publishes all 16 Groups and inserts 128 Seal tickets together. Closing 256 staged Groups took 78 sends in one transaction. |
| Close with 1 or 8 of 16 grants used | 34 / 27 | Each undispatched grant contributes a separate DELETE in the writer transaction. |
| OpenRead for 16 / 256 sealed Groups | 8 / 10 | One mapping range and one bulk Group read per page of 128. An unchanged sealed map took 6 sends. Cached SDK data requests reach CS directly. |
| Healthy Seal claim / receipt for 128 slots | 8 / 9 | One transaction for each batch. The claim sends include a pool reset. The receipt sends include one prepare. |
| DeleteBlob after Close / FTruncate on 16 Groups | 18 / 14 | Each commits the logical decision once. Physical removal runs later. |
| Physical Delete receipts for 32 healthy slots | 352 | 32 transactions, each with ten statements through COMMIT and a pool reset. |
| Truncate to zero for 1 / 16 / 256 sealed Groups | 16 / 31 / 276 | One foreground transaction. It removes each old mapping with an individual DELETE and writes detached work in batches. |

The command counts measure healthy, uncontended operations. They do not predict latency by
themselves. For example, a single 128-ticket INSERT still creates 128 indexed rows. A bulk
mapping removal would have to preserve the old Group identities, the audit records of actual
removals and the atomic publication of the new EOF before an offset can be reused.
[Writer grants](../../src/metaserver/private_groups.cc) · [Seal and Delete receipts](../../src/metaserver/unit_receipts.cc) · [Suffix removal](../../src/metaserver/resize.cc)

In the 128-slot claim, PostgreSQL selected and locked the due tickets, locked the distinct
Groups, then updated the ticket owners, generations and deadlines in bulk. Completing the batch
locked the tickets and Groups again, finalized the matching tickets in one UPDATE and saved the
changed Group records in bulk. The RPCs occur between these two transactions. An ordinary
Delete completion took a separate serializable transaction for each slot, including a
savepoint, the current ticket and catalog reads, the writes and the commit. A batch implementation
can validate one Group once and commit the accepted subset as long as each slot still matches
its claim generation, decision revision and physical UID. [Claim algorithm](../../src/metaserver/background/work_claim.cc) · [PostgreSQL task adapter](../../src/metaserver/sql/physical_tasks.cc)

<a id="first-openwrite-review"></a>

## First OpenWrite after the Sync, Close and Seal merge selection

On December 2, 2026, both builds used row-locked private Group publication at Sync and CloseHandle,
the native MS heap and one overlapping page of physical Seal receipts. The selected build
(`85ae05f`) grants the first writer in its normal serializable transaction. The experimental build
(`aa1deab`) also uses a placement snapshot and a row-locked grant for a newly created Blob.
One successful OpenWrite RPC grants the same Group window in both builds. Main subsequently adopted
the first-writer path tested in the experimental build.

One MS and one RS served real loopback RPCs with native PostgreSQL 15.19 on tmpfs. The 32-vCPU
Xeon 8582C VM ran both Clang 16/libc++ Release builds with all CPUs available. PostgreSQL used
512 MiB of shared buffers, a 1 GiB WAL target and durable commits. Each trial warmed 16 Blobs,
then attempted to create, open and close 2,048 fresh 4 GiB Blobs. Each Blob had 16 EC_UAW 4+2 Groups
with 512 KiB stripes and 64 MiB Chunks. The simulated CS supplied per-slot receipts. Each completed
trial verified the EOF, all Groups and all 262,144 physical Seal completions.

Each load ran in selected, experimental, experimental, selected order. Values are arithmetic means
of the two completed runs per build, including the two per-run p99 values. RPC latency includes
retries on a busy OpenWrite or CloseHandle. The serialization count covers all foreground methods.
[Individual runs and incomplete trials](samples/metaserver/85ae05f-first-openwrite.csv)

| Offered Blobs/s | RPC workers / PG sessions | Build | Verified runs | Foreground Blobs/s | OpenWrite p99 (ms) | CloseHandle p99 (ms) | Foreground SQLSTATE 40001 per run | Whole-run Seals/s |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 96 | 8 / 8 | Selected | 2/2 | 95.98 | 11.07 | 12.66 | 4.5 | 12,176 |
| 96 | 8 / 8 | Experimental | 2/2 | 95.97 | 10.11 | 12.39 | 0 | 12,176 |
| 512 | 24 / 24 | Selected | 0/2 | — | — | — | — | — |
| 512 | 24 / 24 | Experimental | 2/2 | 510.83 | 6.34 | 10.49 | 6.5 | 17,804 |
| Unpaced | 24 / 24 | Selected | 2/2 | 1,118.13 | 92.24 | 25.21 | 2,790.5 | 14,646 |
| Unpaced | 24 / 24 | Experimental | 2/2 | 1,329.27 | 19.29 | 29.59 | 367.5 | 14,597 |

At 512 offered Blobs/s, CreateBlob returned `Busy` with a `Conflict` cause in both selected runs.
The driver stops on that catalog response. Those runs supply no throughput or latency estimate.
A separate PostgreSQL regression forces a serialization rejection while inserting the alias. It
checks that the name and operation receipt are absent, then retries through a peer MS and verifies
that both MS instances return the same Blob ID. [Atomic Create regression](../../tests/ut/postgres_metastore_test.cc)
At saturation the experimental grant raised foreground throughput by 18.9% and reduced OpenWrite
p99 by 79%. CloseHandle p99 rose by 4.4 ms at the higher delivered rate and physical Seal throughput
changed by less than 1%. This experiment measures first opens on distinct Blobs. A long-lived writer
pays that cost once.

To reproduce, run `tests/benchmarks/metaserver_node_postgres.py` with `--workload mixed --blobs 2048
--warmup-blobs 16 --stripe-kib 512 --groups-per-blob 16 --group-window 16 --physical-max-inflight 128
--pg-shared-buffers-mib 512 --pg-max-wal-mib 1024 --rounds 1`, supplying the build directory and a fresh
output path. Use 32 clients for the 96/s case and 64 for the other two cases. Set the worker count, pool
size and arrival rate from the table. Omit the arrival-rate option for unpaced runs.

<a id="private-sync-capacity"></a>

## Atomic batch Sync and single-node capacity under concurrent writers and readers

Measured December 2, 2026 on a Xeon Platinum 8582C KVM guest with 16 SMT cores (32 logical CPUs). One production
MS listener and its background worker ran against
native PostgreSQL 15.19 on tmpfs. The fixture used a 1 GiB shared buffer pool, a 2 GiB WAL target, fsync, full-page
writes and synchronous commits. Clang 16 and libc++ built the Release binaries. A separate RS registered 128 disks
on eight logical storage nodes. A simulated CS checked the physical unit identities, revisions and Seal lengths.
There was no Blob payload traffic or physical SSD in the measurement.

### Publishing sixteen private Groups

Each writer held a distinct 4 GiB Blob with sixteen EC_UAW 4+2 Groups, eight physical slots per Group, 64 MiB
data units and a 512 KiB stripe. The publication fixture obtained its grants and collected the simulated receipts
before starting the clock. One timed RPC published EOF and the sixteen Groups. An independent OpenRead checked
every Group and offset before Close. The test then drained and checked all 262,144 durable physical slots for
2,048 Blobs. The active tail remains writable at Sync. Its eight Seal tickets become due at Close.

The parent already read and saved Group records in batches of sixteen. It ran Sync at serializable isolation.
The candidate reserves the operation ID and locks the owning Blob, writer Session and relevant Group rows in
one transaction. It validates ownership, sequence and each receipt before publishing the map, replay decision
and physical work together. An ineligible or rejected attempt rolls back before the general decision path runs.
[Writer admission](../../src/metaserver/lifecycle.cc) ·
[Group batches](../../src/metaserver/private_groups.cc) · [PG race and replay regressions](../../tests/ut/postgres_metastore_test.cc)

Both arms linked the same benchmark objects. An A–B–B–A sequence used a fresh database per trial, 64 callers,
32 MS workers and 32 foreground PG sessions. Each completed every Sync and subsequently verified every slot.
Busy/Conflict counts include intermediate RPC replies retried with the same operation ID.

| Service revision | 16-Group Syncs/s | Sync p50 (ms) | Sync p99 (ms) | Intermediate Sync Busy/Conflict per trial | Verified slots/s, including map checks, Close and drain |
|---|---:|---:|---:|---:|---:|
| Parent `fc1c2f9` | 226–227 | 246.16–250.15 | 753.23–757.76 | 21,372 / 21,564 | 12,591–12,714 |
| Guarded `afa47fe` | 1,929–1,956 | 30.37–31.28 | 81.33–101.53 | 0 / 0 | 13,599–13,641 |

The mean foreground rate improved 8.58 times. Whole-run slot completion improved 7.6%. Two earlier parent
mixed-lifecycle runs at an offered 96 Blobs/s stopped on CreateBlob Busy/Conflict and produced no verified
capacity result. The two guarded runs at that rate completed every writer with a Sync p99 of 11.19–11.30 ms.
[Trial results, including incomplete attempts](samples/metaserver/afa47fe-publication-trials.csv)

The cross-batch regression locks Group 17 on another connection. A second MS observes the old one-byte map
and zero Seal tickets while the publisher waits. A malformed last proof also preserves that old state. Losing
the successful COMMIT reply returns OutcomeUnknown. Replaying the same operation after restart yields the
17-byte map and exactly 48 predecessor Seal tickets. Closing the tail brings the total to 51. This test uses
three replicas and checks every logical byte against the corresponding Group.

For a write-only steady run, one MS accepted 8,192 complete writer lifecycles at 127.99/s for 64.01 s.
Sync p99 was 11.31 ms and Close p99 was 7.88 ms. It returned zero Sync conflicts. At the last Close, 904 of
1,048,576 physical slots were outstanding. All finished 0.26 s later (16,316 verified slots/s including drain).
An unpaced burst of 4,096 writers reached 1,345 lifecycles/s in its 3.05 s foreground phase.
Its 524,288 physical slots took 29.49 s overall (17,778/s). For repeated advances of the same active tail,
512 independent Blobs each published 128 distinct stripe-aligned positions at 14,688–14,734 Sync RPCs/s. These
workloads distinguish foreground burst capacity, physical completion capacity and the cost of publishing fresh
progress on an existing mapping. [Writer trials](samples/metaserver/afa47fe-publication-trials.csv)

An independent CPU control used 4,096 fresh 16-Group publications, 64 callers, 32 MS workers and 32 foreground
PG connections in all three runs. Unrestricted placement reached 2,089 Sync/s (MS 3.20 cores, PG 17.26).
Restricting PG to eight logical CPUs on eight physical cores reduced throughput to 1,222/s, down 41.5%.
Restricting the MS service threads to those eight CPUs and placing the writer driver on the other eight physical
cores gave 2,126/s. For these publications PG concurrency and its write path constrain useful throughput before
MS exhausts its CPU allocation. Measuring the standalone PG ceiling would require matching these transactions in a
direct SQL workload.

### Simultaneous map reads and Group publication

The writers used 32 clients and offered 64 complete 4 GiB Blob lifecycles/s on one MS with 64 RPC workers
and 64 foreground PG sessions. A second load process used 160 readers against 32 already closed Blobs.
It checked the CRC and complete wire bytes of each map against the originating writer's recorded bindings.
The sampler subtracted the embedded writer threads from MS process CPU. The external reader, other host work
and reported hypervisor steal have separate columns. Service CPU is the sum of MS and the private PG process tree
in the same full one-second intervals. [CPU windows](samples/metaserver/afa47fe-concurrent-cpu.csv)

| Published map | Overlap (s) | Verified opens/s | Completed writers/s | Sync / Close p99 (ms) | MS / PG cores | MS + PG | Both drivers | Host busy |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 48 GiB, 192 Groups | 60.28 | 5,606 | 64.00 | 53.40 / 34.87 | 12.14 / 18.36 | 30.49 | 0.63 | 31.55 |
| 128 GiB, 512 Groups | 63.33 | 2,340 | 63.77 | 81.82 / 61.21 | 12.52 / 18.38 | 30.90 | 0.42 | 31.82 |

The two dedicated runs verified 344,000 and 160,000 map opens, respectively, and 524,288 physical slots each.
Both observed zero steal. The two services occupied 95.3% and 96.6% of the 32 logical CPUs during overlap.
At 128 GiB, 490,312 slots remained at the foreground barrier and the worker took a further 25.70 s to drain.

The previous 48 GiB trial delivered 44.41 of the offered 64 writers/s with a Sync p99 of 2,124.45 ms.
The current run delivered 64.00/s at 53.40 ms while serving 5,606 verified map opens/s. The previous reader
issued 340,000 calls and the current reader issued 344,000. Both ran against one MS with the same resource settings.
At the last Close, 419,600 physical slots still needed confirmation in the current run. After foreground
completion the worker took 18.41 s to finish them. Sustained capacity requires a bounded queue under ongoing
arrivals. [Prior trial](#synchronized-close-capacity) · [Per-trial rates and backlog](samples/metaserver/afa47fe-publication-trials.csv)

### PostgreSQL waits and alternatives

A separate PG sampling run on the statement-packing prototype observed 277 backends waiting on `BufferContent`
during physical-task inserts and 138 during catalog inserts, counted across successive snapshots. WAL insertion waits also appeared on both statements. During repeated
advances of a published tail the most frequent wait was on the authority and schema-version query. These are
counts of backends seen by periodic samples. A wait on `BufferContent` identifies contention while accessing a
shared buffer. It can occur with the entire database on tmpfs. [PG wait samples](samples/metaserver/afa47fe-postgres-waits.csv) ·
[PostgreSQL 15 wait events](https://www.postgresql.org/docs/15/monitoring-stats.html#MONITORING-PG-STAT-ACTIVITY-VIEW)

| Experimental change | Observed result | Branch decision |
|---|---|---|
| Combine the fresh tail's reverse bindings with predecessor rows and reuse the already locked single-Group record | 1,922–1,951 fresh Sync/s in the control and 1,925–1,957 in the probe. For 128 successive real tail advances, 14,688–14,734 vs. 15,126–15,216 Sync/s. | Keep the existing statements. The gain on growing tails was about 3%. |
| Eight hash partitions for lifecycle tasks by task ID | Fresh Sync rose from 1,948 to 1,985/s. Finishing the 262,144 physical slots took 87.1 s vs. 19.0 s in the unpartitioned control. | Keep the current table and indexes. |
| Also hash the Group catalog by record key | 1,959 fresh Sync/s. Physical completion took 87.5 s. | Keep the current catalog. |
| Acquire the schema-version row lock once and recheck authority before commit | 14,979 active-tail Syncs/s, about 2% above the control. | Keep the existing schema guard. |
| Hold a shared relation lock on the schema-version table for guarded writers | A local PG function implementing the stronger lock reached 15,077 active-tail Syncs/s, about 2.5% above the control. It can block schema updates for other components. | Keep the component-scoped row lock. |

### Verification

Formatting and all 72 unit cases passed with Clang and libc++. The MS chaos runner passed 90 trials and the SDK
runner passed 42. The RS and single-disk campaigns passed, and real-process cluster chaos passed all 19 scenarios,
including disk return and writer takeover. Production installation, version checks, public C and C++ synchronous
and asynchronous examples and the README random-read example passed. The local install test used the private
`psql` launcher so its unpacked libpq was available after the test cleared the SDK process library path.

### Reproduction

Build both load generators and the RS with the normal PostgreSQL and Photon Release configuration. Each invocation
needs a new output path. The first command times the publication RPCs. The second keeps an independent stream of
verified 128 GiB map reads on the same listener while foreground writers create, open, Sync and Close 4 GiB Blobs.
Every CPU sample in the second command requires active reader and writer processes and a stable set of writer threads.

```sh
cmake --build build --target metaserver_node_bench metaserver_map_rpc_bench kytestore_rootserver
export KYTE_TEST_PG_DATA_ROOT=/dev/shm
export KYTE_PG_IO_TIMEOUT_SECONDS=15 KYTE_PG_POOL_WAIT_MS=12000 PGGSSENCMODE=disable
python3 tests/benchmarks/metaserver_node_postgres.py --build build --output groups.csv \
  --workload publish --warmup-blobs 1 --blobs 2048 --clients 64 --groups-per-blob 16 \
  --rpc-workers 32 --ms-pool-size 32 --physical-max-inflight 128 --rounds 1 \
  --pg-shared-buffers-mib 1024 --pg-max-wal-mib 2048 --cpu-windows
python3 tests/benchmarks/metaserver_node_postgres.py --build build --output overlap.csv \
  --workload mixed --warmup-blobs 32 --blobs 4096 --clients 32 --arrival-blobs-per-second 64 \
  --sync-before-close --concurrent-map-groups 512 --map-clients 160 --map-calls 160000 \
  --rpc-workers 64 --ms-pool-size 64 --physical-max-inflight 128 --rounds 1 \
  --pg-shared-buffers-mib 1024 --pg-max-wal-mib 2048 --cpu-windows
```

<a id="synchronized-close-capacity"></a>

## Synchronized Close and single-MS CPU capacity

Measured on December 2, 2026. The parent `c890b60` already used a guarded transaction for confirming private Groups
at Close. After Sync made the last Group visible, that transaction rolled back its reservation and retried under
serializable isolation. Candidate `06417ea` also accepts a private writer with exactly one healthy, published
active Group, no staged predecessors and confirmed progress. It locks the Blob, writer Session and Group in that
order. The transaction publishes EOF, releases the lease and queues the Seal tickets in the same commit. The
general path handles isolation, damage, fencing, pending ownership and uncertain writes. A duplicate operation still
replays its original decision. [Close admission](../../src/metaserver/lifecycle.cc) ·
[Operation reservation and replay](../../src/metaserver/service.cc)

### Foreground Close after Sync

Each completed trial published 2,048 independent 4 GiB Blobs, then verified all 262,144 physical slots.
Each Blob contained 16 EC_UAW 4+2 Groups with a 512 KiB stripe and 64 MiB data units. A simulated CS validated
each physical identity, revision and length. Both arms used Clang 16, libc++, one real MS RPC endpoint, eight RPC
workers, eight foreground PG sessions and the same CPU placements. PG 15 ran on tmpfs with fsync, full-page writes
and synchronous commits. CPU access and durability were identical within each comparison.

| Offered Blobs/s | Service | Completed Blobs/s | Close p50 / p99 (ms) | Close Busy/Conflict | Sync p99 (ms) |
|---:|---|---:|---:|---:|---:|
| 64 | Parent | 63.99 | 3.40 / 12.06 | 33 | 25.87 |
| 64 | Guarded published tail | 63.99 | 2.75 / 8.46 | 0 | 19.39 |
| 96 | Parent, standard runner | 92.60 | 18.69 / 72.91 | 930 | 779.41 |
| 96 | Guarded published tail, two standard runs | 95.78–95.83 | 2.45–2.50 / 5.89–6.17 | 0 | 219.96–236.86 |

The 64/s pair sampled PG statements and waits during the trial. At this rate both arms drained about 8,140 physical
Seals/s including the foreground interval. The parent had 128 tickets pending at the last Close and the candidate had
768. These measurements cover the case where the final active Group is the only remaining grant. A partially used
grant window takes the general path. [Per-trial results and incomplete runs](samples/metaserver/06417ea-close-trials.csv)

At 96/s, four of the eight standard or instrumented attempts stopped on a CreateBlob Busy/Conflict before the run
could verify every writer. Each arm had two incomplete attempts. The table uses fully verified standard runs for
the 96/s comparison. The completed instrumented parent also recorded a Close p99 of 83.55 ms and 991 Close
conflicts. Per-method Close improvement and reliability of the entire lifecycle are separate acceptance criteria.

The full local PostgreSQL unit suite passed all 72 cases. MS chaos passed 90 trials across three seeds. The
real-process cluster campaign passed all 19 fault scenarios with replica, EC_AW and EC_UAW layouts in its
coverage. The PG regression uses a second MS to submit an observation before or during Close. A damaged slot remains excluded
from the read map and acquires a repair ticket alongside the three Seals. It also checks a stale writer epoch and a
lost successful COMMIT reply followed by replay on a restarted service. With the earlier admission predicate
restored, the healthy published-tail regression failed its transaction-count assertion.
[PostgreSQL contract](../../tests/ut/postgres_metastore_test.cc)

### One standalone MS and PostgreSQL under sustained load

A writer first closed 32 Blobs of 48 GiB each and verified all 49,152 physical Seal slots. The seed process then
exited. The measured `kytestore_metaserver` booted against that same catalog. A separate driver decoded each
published map and compared its Blob ID, EOF, offsets and 192 Group IDs to the creating writer's manifest.
Every timed network reply passed frame and body CRC validation and a byte-for-byte comparison against the captured
map. The load measures metadata RPCs. The logical Blob payloads stay outside this fixture.
[Driver](../../tests/benchmarks/metaserver_map_rpc_bench.cc) · [Private PG fixture](../../tests/benchmarks/metaserver_map_postgres.py)

The host exposed 32 logical CPUs on 16 SMT cores. The service used 64 RPC workers and 64 PG sessions,
with 160 concurrent reader calls. CPU columns report CPU-seconds per wall second. MS accounts for its own PID,
PG includes its backends, and the load process is measured separately. The two controls assign eight logical
CPUs on eight distinct physical cores to one component and leave the other component unrestricted.

| CPU placement | Verified reads | Reads/s | Read p99 (ms) | MS cores | PG cores | Driver cores | Host busy cores |
|---|---:|---:|---:|---:|---:|---:|---:|
| Unrestricted, first run | 360,000 | 5,870 | 34.11 | 12.53 | 18.02 | 0.58 | 31.62 |
| Unrestricted, second run | 360,000 | 5,877 | 34.13 | 12.46 | 18.06 | 0.58 | 31.65 |
| Unrestricted, final driver build | 360,000 | 5,898 | 33.91 | 12.52 | 18.02 | 0.59 | 31.63 |
| Only PG limited to eight | 120,000 | 3,726 | 49.16 | 6.92 | 7.99 | 0.35 | 15.58 |
| Only MS limited to eight | 120,000 | 4,727 | 42.02 | 7.84 | 13.36 | 0.50 | 22.12 |

The three unrestricted measurements lasted 61 seconds each with zero reported steal. MS and PG together occupied
30.52–30.55 logical CPUs on average, about 95.4% of the host. Reducing PG's available CPUs reduced throughput by
36.5%. Reducing the MS CPU set reduced throughput by 19.5%. This establishes a useful workload with substantial
CPU demand in both services. In the separate 4 GiB writer-only burst the combined average was 24.76 cores.
In the 28 interior two-second performance-log intervals of the final run, the median was 5,907 RPCs/s with zero
failures. The sum of RPC processing wall times per wall second was 62.99, including PostgreSQL waits inside the
64-worker service. Process CPU was measured independently.

At the maximum public Blob size of 128 GiB, each map described 512 Groups. A further run completed 150,000 verified
opens in 61.48 seconds (2,440/s, p99 81.18 ms). MS used 12.88 cores, PG 18.07 and the driver 0.37. The two
services accounted for 30.96 of 32 logical CPUs and total host busy time reached 31.85, with zero recorded steal.
[One-second windows and totals](samples/metaserver/06417ea-process-cpu.csv)

```sh
cmake --build build --target metaserver_node_bench metaserver_map_rpc_bench kytestore_metaserver kytestore_rootserver
python3 tests/benchmarks/metaserver_map_postgres.py --build build --output map-capacity.csv
```

### Concurrent Close, reads and drain

One MS served an independent stream of 48 GiB map opens while 32 writer clients offered 64 new 4 GiB Blob
lifecycles/s. Each writer called Sync and Close. The independent reader completed 340,000 verified maps in
72.62 seconds (4,682/s). During the 67 full one-second writer windows numbered 3 through 69 both streams were
active. MS averaged 10.74 cores and PG 18.85. The embedded writer driver used 0.14 cores during these windows.
The host averaged 30.58 busy cores. The whole writer phase extended past the final map response.

| Completed Blobs | Delivered Blobs/s | Close p99 (ms) | Sync p99 (ms) | Close Busy/Conflict | Pending at last Close | Verified physical slots |
|---:|---:|---:|---:|---:|---:|---:|
| 4,096 | 44.41 | 45.55 | 2,124.45 | 0 | 194,688 | 524,288 |

Final drain took 15.75 seconds. The healthy Close optimization prevented Close transaction conflicts under this
pressure. Sync still published the 16 Groups and its latency limited writer progress. The concurrent trial missed
its offered writer rate. Independent foreground rate, pending work and final verification are all required when
estimating sustainable cluster capacity from these measurements.
[Concurrent load harness](samples/metaserver/06417ea-concurrent-map-probe.patch) ·
[Verified writer and drain totals](samples/metaserver/06417ea-close-trials.csv)

To replay this diagnostic, apply the harness patch in a scratch checkout of the driver revision and rebuild
`metaserver_node_bench`. Set `KYTE_MIX_PROBE` to an empty private directory. Start
`metaserver_node_postgres.py` with one instance, the mixed workload, 4,096 Blobs, 32 writer clients, 64 RPC
workers, 64 PG sessions, 32 warm-up Blobs, 128 physical requests in flight, 64 offered Blobs/s, a 512 KiB stripe,
1,024 MiB shared buffers, 2,048 MiB max WAL, one round, `--sync-before-close` and `--cpu-windows`.
The harness publishes the MS PID and port in `port`. Run `metaserver_map_rpc_bench PORT MANIFEST 160 340000` against
the published manifest. Create the empty `go` marker when the reader prints `begin_reads` and create the `done` marker
after the reader successfully exits. The process keeps its MS alive through final map and ticket verification.

### Schema lock experiment

On a separate build, ordinary catalog transactions acquired a shared relation lock on the version ledger before
their first snapshot. Both authority and durability checks remained in place. The parent instead locked the
version tuple for sharing. Across the entire baseline fixture the combined authority and version query ran
465,757 times and accumulated 418.5 backend-seconds. That includes the reader and writer activity.
In a 6,144-Blob trial with 32 additional read opens per Blob, foreground throughput
rose from 415 to 471 Blobs/s, while Close p99 rose from 68.90 to 73.29 ms. The writer-only control moved from
1,490 to 1,524 Blobs/s and Close p99 from 71.17 to 72.28 ms. Under the dedicated 192-Group read load the probe
reached 5,951 maps/s, about 1.3% above the parent-locking design. Version publication would also take a conflicting
lock across the shared component ledger. The results support retaining the current version pin for Close.
[PostgreSQL table-lock semantics](https://www.postgresql.org/docs/15/sql-lock.html) ·
[Workload comparisons](samples/metaserver/06417ea-close-trials.csv)

<a id="close-publication-locks"></a>

## CloseHandle publication, PostgreSQL contention and Seal throughput

Measured on December 2, 2026, on a 32-vCPU Xeon 8582C VM (16 cores, two SMT threads per core).
The baseline is `f485335`, PostgreSQL 15, schema 28, Clang 16 and libc++ in Release mode.
The Close fixture used one MS, one RS, real loopback RPC and a fresh PostgreSQL primary on tmpfs with
`fsync`, `full_page_writes` and `synchronous_commit` enabled. The default 4 GiB Blob had 16 EC_UAW 4+2
Groups, a 512 KiB stripe and 64 MiB Chunks. The workload supplied valid device evidence for eight
slots per Group, including two redo slots. It verified every published EOF, Group and durable slot
after drain. The simulated CS makes these metadata-plane rates independent of SSD bandwidth.
[Per-run results](samples/metaserver/f485335-close-publication.csv) · [Per-second CPU](samples/metaserver/f485335-close-cpu-windows.csv)

Close latency here starts when the driver submits the writer's MS RPC and includes Busy retries
and the final reply. An application can also wait for its handle's queued operations before issuing
this RPC. A read-only handle closes locally and has no MS publication latency.
[SDK handle close](../../src/sdk/blob_io.cc)

### Where Close spent its time

A diagnostic baseline of 1,024 independent Blobs produced 10,977 PostgreSQL serialization failures
across the foreground methods. The server reported a read/write dependency pivot in these failures.
8,623 aborts surfaced at an insert into `ms_records`. Predicate locks were visible on shared index
pages and heap tuples. The failure site identifies where PostgreSQL aborted the transaction. It does
not identify a particular pair of Blob IDs. The instrumented baseline below counted Close-specific
busy replies separately from foreground SQLSTATE `40001`. [PostgreSQL transaction isolation](https://www.postgresql.org/docs/15/transaction-iso.html)

A separate single-client PG statement trace identified each committed Close by its physical Seal
insertion. All twelve warm transactions used 19 statements on main and 18 on the candidate,
including BEGIN and COMMIT. Each variant used **one** INSERT to publish all 128 physical tickets.
The candidate removed the business SAVEPOINT. The remaining commands covered two authority checks,
four catalog reads, the lease clock, six catalog writes, owner deletion and the Session expiry task.
The first Close in each fixture also needed three statements to reserve an ID range. The large
latency improvement at 96/s came from avoiding failed transaction attempts.
[Per-Close PG command counts](samples/metaserver/f485335-close-sql.csv)

A separate prototype bound arrays only for varying fields when inserting new Seal tasks. PostgreSQL
supplied the five initial claim fields, including the empty owner and zero generation. Both versions
wrote identical task rows. At 96 callers and 32 PG sessions, foreground throughput changed from
1,501 to 1,491 Blobs/s and whole-run Seal throughput from 19,764 to 20,469/s. At a fixed 96 Blobs/s,
Close p99 changed from 12.18 to 11.85 ms. The existing insert path remains the simpler choice.

| Offered Blobs/s | Server | Close p50 / p99 (ms) | Close Busy/Conflict | All foreground 40001 | Pending at last Close | Whole-run Seals/s |
|---:|---|---:|---:|---:|---:|---:|
| 64 | Main | 7.73 / 113.78 | 2,306 | 2,320 | 384 | 8,145 |
| 64 | Guarded Close | 7.11 / 12.36 | 0 | 0 | 384 | 8,154 |
| 96 | Main | 121.25 / 463.89 | 20,805 | 21,458 | 257,536 | 6,157 |
| 96 | Guarded Close | 6.88 / 12.26 | 0 | 6 | 102,912 | 9,005 |

Each row covers 2,048 Blobs and 262,144 physical decisions. PostgreSQL used eight physical cores,
MS six and the driver two, with separate masks. Both sides used the same benchmark counters and
bounded backlog probe. An independent 4,096-Blob pair at 96/s gave Close p99 of 455.56 and
12.03 ms, respectively. Backlog fell from 519,232 to 83,200. At 64/s both servers already
kept up with the offered data, so the principal gain was tail latency.

At 96 Blobs/s offered, a 256 MiB Blob containing one Group had a Close p99 of 9.29 ms on main
and 8.10 ms with all server candidates. Both completed 96 Blobs/s. With 8 GiB Blobs spread over
32 Groups, main completed 77.4 Blobs/s at 1,375 ms Close p99 and returned 7,372 Close Busy/Conflict
replies. The candidate completed 95.9 Blobs/s at 16.51 ms Close p99 with zero Close conflicts.
This case crosses a grant window. A separate 128 GiB Blob spanning 512 Groups published its EOF
and finished all 4,096 physical confirmations. The capacity-boundary case is one sample.

### Close immediately after Sync

An independent pair published all 16 Groups with Sync, then closed the already visible last Group.
Each server received 2,048 4 GiB Blobs at an offered 96/s, with 16 warm-up Blobs and the same pinned
8-worker, 8-session fixture. Both verified 262,144 physical slots after drain.

| Server | Delivered Blobs/s | Sync p99 (ms) | Subsequent Close p50 / p99 (ms) | Close Busy/Conflict |
|---|---:|---:|---:|---:|
| Main | 76.6 | 957.15 | 18.98 / 89.02 | 948 |
| All server candidates, published Group uses serializable Close | 94.3 | 755.79 | 18.68 / 74.77 | 984 |
| Experimental admission of the sole published Group | 95.9 | 217.28 | 2.39 / 5.57 | 0 |

Here the 16-Group publication moves into Sync, and Close finalizes one visible Group. The confirmed
private Close optimization applies to a writer with no published active Group. Use
`--sync-before-close` with the mixed workload to measure this case separately.

The last row is a separate prototype. It also admitted a private writer with zero staged Groups
and a single remaining grant equal to the active Group ID. At 64 offered Blobs/s, 1,024 lifecycles
on the candidate and prototype both sustained the offered rate. Close p99 fell from 10.35 to
7.03 ms and Close conflicts from 14 to zero. One preliminary 96/s prototype trial ended on a
CreateBlob Busy response and produced no complete measurement. Extending admission to a visible
Group also reaches physical isolation, repair and fencing decisions. The experimental predicate
is confined to the benchmark comparison. A production candidate should admit only a healthy
Group under its lock and exercise concurrent inspection, truncation, session expiry and replay. The
[subsequent healthy-tail candidate](#synchronized-close-capacity) narrows and tests this admission.
[Active Group finalization](../../src/metaserver/lifecycle.cc)

### High concurrency and background work

| Candidate or control | Set-up | Measured effect | Review decision |
|---|---|---|---|
| Guarded Close `c0863c0` | Independent writers, confirmed private Groups | 97.4% lower Close p99 at 96/s | Evaluate independently. The operation, Blob, live Session and Groups are protected until commit. Uncertain and rejected decisions use the existing serializable path. |
| Native MS heap `f9c2af9` | 64 callers, 24 workers/PG sessions, 2,048 unpaced lifecycles | 658 to 932 Blobs/s, MS foreground CPU from 8.33 to 4.73 cores | Keep the configured allocator. The standalone MS has no process heap ceiling. CS still enforces its budget. |
| First private writer `1eec55c` | Same unpaced geometry on the native heap | 932 to 1,174 Blobs/s, foreground 40001 from 2,995 to 270. Close p99 moved from 30 to 84 ms at the higher accepted rate. | Adopted after the [matched comparison](#first-openwrite-review). |
| One concurrent receipt page `833d9a9` | 2,048 Blobs at 128/s with eight workers | Whole-run Seals/s from 9,296 to 14,135. Pending work from 166,272 to 55,680. Close p99 from 11.38 to 11.13 ms. | Separate choice. Uses one extra blocking SQL thread and at most one extra physical PG connection. |
| Explicit SQLSTATE 53200 `cdea4cf` | 64-worker stress then an injected server rejection on a real connection | An explicit server resource failure reached the caller as OutOfMemory. Lost COMMIT replies still follow the uncertain-outcome contract. | Correctness candidate. The incomplete stress run contributes no throughput result. |

With 128 callers, 64 workers and 4,096 unpaced Blobs, overlapping claim and receipt improved whole-run
Seal throughput from 12,405 to 19,041/s. Foreground changed from 1,138 to 1,098 Blobs/s and Close p99
from 96.7 to 164.5 ms in that pair. Operators sensitive to burst p99 should evaluate the background
candidate separately. The overlap preserves one cursor, the global RPC limit and at most two packets
per disk. The catalog still validates generation, UID, decision revision and EOF before committing the
Group bitmap and ticket together.

With a simulated 1.5 ms execution delay per disk packet at 96 Blobs/s, Close p99 was 10.89 ms and
512 of 262,144 slots remained at the last Close. Changing pressure detection from pool occupancy
to actual foreground checkout waits gave 11.75 ms and 256 remaining slots in the same fixture.
Under read-heavy unpaced traffic it raised whole-run Seals/s from 11,156 to 12,424 but reduced
foreground throughput from 172 to 166 Blobs/s. The pressure change was deferred.

The charged-heap profile placed 43.7% and 23.8% of user samples in global heap charge and release
at 24 workers. A separate public SDK driver and the standalone MS verified 150,000 name-to-ID
mappings for both allocators at 32 workers. Empty Create throughput changed from 41,668 to
41,873/s. A 16-worker standalone trial achieved 47,746/s using 2.49 MS cores, 9.72 PG cores
and 4.71 driver cores. This control isolates the benefit to the allocation-heavy Group publication
workload. [Standalone Create trials](samples/metaserver/f485335-standalone-create.csv)

### Capacity and limits

A warm 12,288-Blob burst with 64 workers published 1,430 Blobs/s over 8.59 s. It left 1,570,752
Seals pending at the last foreground reply and confirmed 20,382 Seals/s over the whole run. With
80 workers and 16,384 Blobs the rates were 1,357 Blobs/s and 20,470 Seals/s respectively.
The latter figure represents about 160 complete 4 GiB Blob lifecycles/s across this fixture.
At both worker counts the logically closed Blobs accumulated physical confirmations faster than the
worker could drain them.

The 80-worker foreground used 6.31 MS, 18.78 PG and 1.07 load-generator cores on average. After
the initial full-concurrency connection ramp, most one-second MS+PG windows used 24.4–25.1 out of
32 logical CPUs. The initial pool expands lazily. A separate DWARF profile traced most of its
OpenSSL algorithm-fetch samples to `PQconnectdbParams` during PostgreSQL authentication.
Whole-burst CPU includes this work. The steady-state windows exclude partial driver populations
and count hypervisor steal separately. The host benchmark shares an executable with the driver,
subtracts its timed threads and reports process attribution separately from host utilization.
Closing 4,096 Blobs at 64 workers produced 524,288 new task rows. Their bulk insert was the top
statement by cumulative PostgreSQL execution time. Its 4,096 calls used 74.22 cumulative backend
seconds and generated 312.6 MB of WAL. Shared wait samples included `BufferContent` and `WALInsert`.
Statement totals sum the execution time from concurrent PG backends.
The device simulator used less than 0.1 s of cumulative execution during that drain. PG writers
and the physical coordinator both constrain throughput.
[Normalized PG statement totals](samples/metaserver/f485335-pg-statements.csv)

A further stress run established up to 120 foreground PG sessions with 128 RPC workers, 128 clients,
128 warm-up Blobs and a 15 s PG I/O timeout. The private primary allowed 220 connections. Local SCRAM
authentication remained enabled, with GSS encryption negotiation disabled for loopback. During the
8,192 measured lifecycles, MS plus PG used 24.05–24.84 logical CPUs in full one-second samples.
Foreground throughput was 1,419 Blobs/s, Close p99 was 86.96 ms and whole-run confirmations were
19,705/s. All 1,048,576 slots were verified. An earlier cold connection-ramp failure is excluded.
Increasing the geometry to 64 Groups per Blob (16 GiB) and adding twelve full-map readers per
Close on 80 workers used 23.56–24.97 combined CPUs over 17 full windows. That run published 3,072
Blobs, checked 36,864 read maps and verified 1,572,864 physical confirmations.

After opening connections with a parallel warm-up, 12,288 Blobs on unrestricted CPUs published
1,487 Blobs/s. Reserving one physical core for the driver, three for MS and twelve for PG gave
1,538 Blobs/s. Whole-run throughput stayed near 20,000 Seals/s in both cases. Giving the two
services one hardware thread on each of the sixteen physical cores yielded a combined 15.21 of
those 16 CPUs and 1,194 foreground Blobs/s. The restricted mask measures use of one thread per
core. The unrestricted mask measures how much additional work the SMT siblings support.

In a separate unrestricted run, Linux scheduler switch events for the MS threads and the private
PG backends accounted for 23.89 logical CPUs across a 2.95 s foreground window. Counting the union
of both SMT siblings on each physical core gave 14.65 of 16 physical cores with a service task
running. The capture excluded the load threads and counted only matched switch-in/switch-out intervals.
The process CPU cgroup had no bandwidth quota. These measurements leave CPU capacity available on
this host. [Physical-core samples](samples/metaserver/f485335-close-core-occupancy.csv)

In a separate scaling probe, eight hash partitions on `task_id` preserved the primary key and
three logical indexes. All 786,432 decisions were checked. At 64 workers the matched flat table
produced 20,769 whole-run Seals/s versus 5,129/s for the partitioned table. Due scans order by
`(available_at_us, task_id)` across all partitions. The prototype also delivered fewer foreground
Blobs/s (1,238 versus 1,170). These directional runs overlapped local validation. The prototype
was discarded. The branch retains the flat production schema.

### Group-local claim experiment

The following probe assigned each entire Group to one SQL claimant inside the same MS process.
The PostgreSQL table stayed flat. An additional partial index on
`(namespace_id, mod(group_id, N)::integer, available_at_us, task_id)` served a bounded ordered
due scan for one remainder. The sum of all lane limits stayed at 128. A shared per-disk permit
limited execution to two packets per target across claimants. Every slot used the existing claim,
device proof and receipt transactions.

| Claimants | Foreground Blobs/s | Close p99 (ms) | Seals/s including foreground | Seals/s after last Close |
|---|---:|---:|---:|---:|
| 1, branch default | 1,485 | 36.55 | 21,252 | 23,899 |
| 8, disjoint Groups | 1,372 | 40.05 | 74,862 | 129,380 |
| 16, disjoint Groups | 1,360 | 42.32 | 83,127 | 156,324 |

Each row used 8,192 Blobs, 96 clients, 32 foreground workers and 32 foreground PG connections.
Each verified 1,048,576 durable slots. Tasks on distinct disks can still update the same Group
bitmap. A separate eight-claimant disk split completed only 10,051 Seals/s on 6,144 Blobs.
The lower foreground rate and higher Close p99 with Group-local claimants matter for independently
sizing the two paths. In a separate 650 Blobs/s offered run, the 16-claimant prototype accepted
644 Blobs/s and had 77,536 of 1,572,864 slots pending at the last Close.

With 1.5 ms per simulated disk packet and 480 Blobs/s offered over 34.1 s, the same 16 claimants
accepted 479.8 Blobs/s at 13.30 ms Close p99. At the last reply 2,949 of 2,097,152 slots remained,
and the remaining confirmations took 2.04 s. The benchmark validated all maps and slots after drain.

Doubling the physical request limit from 128 to 256 with 16 Group claimants yielded 80,598
whole-run Seals/s, compared with 83,127 at 128. At depth 256, increasing the number of claimants
to 32 delivered 76,888/s. Expanding the foreground pool to 112 PG sessions and 80 RPC workers
with 16 claimants delivered 73,564/s. All three checks kept the two-packet limit on each disk.
The 128-request run remains the comparison point for the proposed design.

Changing PG shared buffers from 512 MiB to 4 GiB and maximum WAL from 1 GiB to 8 GiB changed
whole-run throughput from 21,252 to 20,232 Seals/s with one claimant. With 16 claimants and a
60-connection foreground pool, it changed from 73,794 to 77,323. These are single paired runs.
The measured throughput changes from the larger cache were within 5% in both pairs.

To reproduce the Group probe, apply the linked benchmark patch to a disposable checkout of
`2cbfca1`, rebuild `metaserver_node_bench` and run the fixture with `KYTE_LAB_SHARDS=8` or
`16`. Use a fresh private catalog for each value. The probe uses two PG sessions per claimant
and static target identities. Its in-flight gauge still reflects an individual claimant. Production
adoption needs aggregate gauges, bounded target-state lifetime, startup and shutdown handling for
multiple claimants, and outage and reclaim tests with two MS processes.
[Group-claim benchmark patch](samples/metaserver/2cbfca1-group-claim-probe.patch)

### Verification

The final Clang/libc++ PostgreSQL suite passed all 72 cases. Real PG regressions exercise two MS
instances replaying one Close, a lost commit reply, a rejected proof in the second publication batch,
and a second Blob attaching to a shared Session during Close. The worker regression holds one
receipt while another claim runs, then exercises failed persistence, shutdown and reclaim.
RootServer, MetaServer, SDK and cluster chaos passed their seeded runs. The cluster run covered
19 real-process scenarios. ChunkServer chaos passed its three-trial smoke run. In an additional
four-CS SPDK AIO run, suspending one member of a three-replica Blob left both healthy slots able
to commit their Seal receipts within 81 ms. The returning slot confirmed within 14 ms of resuming.
The SDK verified the original 4 KiB payload after recovery.

A second cluster seed (17011) paused one disk during a three-stripe EC_AW Append and killed the
writer after it received an uncertain outcome. The successor adopted all 24,576 submitted bytes,
verified the original contents, and appended its marker without duplicating data. This exposed an
obsolete assumption in the chaos driver that every EC dispatch contains one stripe. The driver now
tests both single-stripe and coalesced dispatches and validates the actual submitted range and bytes.
Six additional single-disk interruption trials covered Replica, EC_AW and EC_UAW. In the two UAW
trials the successor adopted 8,192 or 24,576 bytes and explicitly retried only the missing 16,493 or
1,224 bytes, respectively. Each recovered Blob was reopened and read after all trials.
Four further MS chaos rounds (seeds 17011 through 17014, 38 lifecycles each) exercised transient
isolation, along with lost RPC and transaction replies. A replica with all routes temporarily hidden
is retried only when the owning MS has a pending inspection. The chaos driver verifies the current
binding and every published byte after recovery. The standard unit suite checks that the original
UID returns for a single-copy Blob and covers multi-stripe EC adoption with missing disks.

Guarded publications intentionally omit the general business savepoint. A storage-level regression
also attempts a partial rollback after inserting a row. The transaction fails, leaves the key absent,
and a peer acquires it immediately. This protects subsequent changes to the business callback.

Build the Release benchmark targets and set the PostgreSQL fixture environment described above.
For a paced baseline, check out `f485335` in a disposable worktree and copy
`tests/benchmarks/metaserver_node_bench.cc` and `tests/benchmarks/metaserver_node_postgres.py`
from `b26c4b8` into that worktree before building. This keeps the server and its allocator at baseline.
Use the same affinities and fixture settings for the candidate. For unrestricted steady-state
samples, add `--warmup-blobs 128 --cpu-windows`. To verify many independent readers, add
`--read-opens-per-blob 96`. The fixture records WAL for setup, the timed workload and verification
combined. Direct SSD performance and a storage-backed PostgreSQL deployment require separate trials.

~~~sh
python3 tests/benchmarks/metaserver_node_postgres.py \
  --build build-release --output close-paced.csv --workload mixed --blobs 2048 \
  --clients 32 --ms-instances 1 --ms-pool-size 8 --rpc-workers 8 \
  --physical-max-inflight 128 --stripe-kib 512 --arrival-blobs-per-second 96 \
  --pg-shared-buffers-mib 256 --pg-max-wal-mib 1024 \
  --pg-cpus 0,2,4,6,8,10,12,14 --ms-cpus 16,18,20,22,24,26 --driver-cpus 28,30
~~~

<a id="ms-rpc-observability"></a>

## RPC telemetry and disk-local Seal batches

### SDK CreateBlob with eight RPC workers

Three interleaved pairs per CPU allocation compared the release MS on `b528268` with the earlier
`0d0d332` launcher set to eight RPC workers. The SDK, RS and driver were identical in each pair. Both
arms used a private tmpfs PostgreSQL 15 primary with fsync, synchronous commit and full-page writes,
eight SQL connections, 16 SDK callers, and 24,576 timed new names per trial. After timing, the driver
checked every name and all 99,080 catalog rows, including warm-up and seed entries. Every candidate
scrape reported exactly 24,770 successful Creates and 24,768 successful Lookups. Each summary below
is the median of three trials. Runs with the larger CPU allocation followed CI completion.

| CPU cores (PG / MS / driver) | Creates/s before → after | Create p50 (µs) | Create p99 (µs) |
|---|---:|---:|---:|
| 4 / 2 / 2, shared test host | 35,000 → 34,145 | 417 → 418 | 928 → 923 |
| 8 / 4 / 4, original peak-test allocation | 55,461 → 55,187 | 274 → 275 | 507 → 522 |

The second comparison reproduces the 50k/s Create-only result through the SDK and the standalone MS.
Its median throughput difference was −0.5%. These short runs exercise reporting counters on the hot
path. They do not quantify the cost of emitting the 30-second log summary. [Paired trials](samples/metaserver/b528268-create-rpc-telemetry.csv)

### Complete lifecycles with the new default

On 2026-12-02, one MS on `b528268` had eight foreground RPC workers, eight foreground PG connections,
one physical SQL session, and 128 physical packet lanes. The driver used 32 clients. The CPU allocation
was eight cores for PG, six for the MS and two for the driver. Each offered rate used a fresh tmpfs PG
catalog with 256 MiB shared buffers, a real RS and MS, and simulated CS responses with no delay. Each
of 4,096 logical 4 GiB Blobs used 16 EC_UAW 4+2 Groups with a 512 KiB stripe, four data units, two
parity units and two redo units per Group. Both runs verified all 65,536 Groups and all 524,288 Seal
confirmations. The observer measured the backlog at the final Close by subtracting durable ordinary
receipts from the known workload and checked all Group bindings after drain.

| Offered Blobs/s | Foreground Blobs/s | Close p50 / p99 (ms) | Pending Seals at final Close | Time to drain (s) | Whole-run Seals/s |
|---:|---:|---:|---:|---:|---:|
| 64 | 64.00 | 7.32 / 92.58 | 512 | 0.18 | 8,169 |
| 96 | 95.82 | 131.52 / 462.85 | 519,456 | 42.73 | 6,134 |

At 96 Blobs/s, foreground publication offers 12,288 new Seal tickets/s. Only 4,832 receipts had
committed at the final Close. The physical worker observed foreground pool saturation 635 times.
Under sustained pressure its admission rule permits at most 32 new tickets per 250 ms. Foreground
checkout waits totaled just 4.74 ms over the run. Pool occupancy and actual checkout waits describe
different conditions. Once the foreground stopped, the worker drained 12,157 Seals/s. Claim, simulated
disk execution and receipt recording accumulated 20.47, 0.12 and 21.62 seconds respectively. PG used
1.27 of its eight assigned cores during drain. Of all 524,288 Seals, 450,491 traveled in 157,206
multi-item packets, averaging 2.87 items per multi-item packet. [Phase measurements and verified counts](samples/metaserver/b528268-paced-lifecycle.csv)

A network metrics scrape after the last Close identified the foreground operations affected by SQL
serialization failures. Of 44,825 RPC attempts that returned Busy with Conflict, CloseHandle accounted
for 43,503 (97.1%), OpenWrite for 1,240, CreateSession for 65 and CreateBlob for 17. The foreground
pool recorded 44,825 SQLSTATE 40001 errors and zero deadlocks. All logical operations eventually
completed. The counters identify the RPC that saw the rejection. Identifying the conflicting rows
or the other transaction requires SQL-level evidence. [RPC outcomes at four observation points](samples/metaserver/b528268-paced-rpc-outcomes.csv)

### First-time Seal on one SPDK AIO disk

On 2026-12-01, a C client submitted the disk-bound Seal batch RPC to a standalone ChunkServer from
`b528268`. The CS storage path was unchanged. Each lane reused one
loopback connection and waited for the preceding packet. The device was a 5 GiB SPDK AIO file on a
shared ext4 virtual block device. The process pinned the CS owner and helpers to separate CPUs. The
host ran UT on the same volume. Each cell covers three shuffled trials with 128 fresh Chunks per trial.
The client created each thin Chunk with 64 KiB capacity and appended 4 KiB before timing. It checked
every reply bit and then read back all 3,072 Chunks to verify the sealed state, physical UID, length,
revision and Seal time. The timed interval includes the RPC, journal and footer I/O.

| Items per packet | One connection, Chunks/s | One connection, packet p50 (ms) | Two connections, Chunks/s |
|---:|---:|---:|---:|
| 1 | 234.5 | 4.19 | 281.0 |
| 4 | 235.9 | 15.83 | 292.3 |
| 16 | 223.4 | 67.23 | 287.6 |
| 32 | 259.0 | 124.57 | 222.2 |

Rates use the total verified count divided by the total elapsed time for each configuration. The
one-item control uses the same batch RPC. At depth two the 32-item trials ranged from 143 to 309
Chunks/s. The experiment validates same-disk batching and illustrates sequential processing inside
a packet. Sizing a production SSD requires measurements with its journal placement and concurrent
foreground I/O. [Per-trial measurements](samples/metaserver/b528268-spdk-aio-first-seals.csv)

For comparison, the earlier 128-disk *simulated CS* workloads on `0d0d332` had a different batch mix.
At 64 logical 4 GiB Blobs/s, 393,601 of 524,288 physical Seals entered 148,950 multi-item packets
(2.64 items per such packet). At 96/s, 450,558 of 524,288 entered 157,105 packets (2.87 per packet).
An indexed claim sees a bounded page of tasks distributed across many targets. Packet capacity alone
does not predict its actual fill. [Verified packet counters](samples/metaserver/0d0d332-single-ms-seal-packets.csv)

<a id="single-ms-pg-capacity"></a>

## Single MetaServer throughput against PostgreSQL

We varied the CPU available to one MS and its PG primary independently. Main `0d0d332` has the same
production sources as the tested release build `89614ae`. The test used Clang/libc++, PostgreSQL 15.19 on
tmpfs, 256 MiB of shared buffers, fsync, synchronous commit and full-page writes. A driver on two separate
cores called the production MS listener through its client. RS and SQL were real. The simulated disks returned
valid replies immediately. These measurements cover metadata operations and transfer no Blob payload.
[Benchmark harness](../../tests/benchmarks/metaserver_node_postgres.py)

### CreateBlob against the same PostgreSQL operation

One public SDK drove eight concurrent callers, a real RS and one MS with eight foreground PG connections.
The control called `public.kyte_ms_create_blob_v1` directly. It used the same serializable isolation,
binary parameter types, four keys and four values per call. We took the bindings from commits made by the
real SDK and grouped them by PG transaction ID. Each arm started with a fresh schema-28 database and the
same number of warm rows. Each measured run created 24,576 fresh names for 64 KiB Replica1 Blobs. Readback
verified all 99,080 operation, name, Blob and alias rows including warmup. The direct control matched
the SDK seed byte for byte. The measured interval excludes fixture setup and verification. PG had eight
cores. The MS and the direct libpq command producer each had six cores. The SDK had a separate two.
[Create workload](../../tests/benchmarks/metaserver_create_rpc_bench.cc) · [Per-trial Create results](samples/metaserver/0d0d332-single-ms-create.csv)

| Eight concurrent callers, medians of three runs | Creates/s | p50 (µs) | p99 (µs) | Share of direct PG throughput |
|---|---:|---:|---:|---:|
| SDK to standalone MS, four RPC workers (default) | 29,490 | 250 | 699 | 59.5% |
| SDK to one MS, eight RPC workers (test setting) | 36,794 | 191 | 584 | 74.2% |
| Direct call, eight PG sessions, prepared input bytes | 49,583 | 109 | 471 | 100% |

The normal new-name path already commits one PG procedure call. Increasing only the MS worker count
improved throughput by 24.8%. The remaining p50 difference of 82 µs at eight workers includes SDK work,
connection setup, transport, dispatch and MS record encoding. The current client opens one TCP connection
per metadata call and the listener closes it after the reply. The benchmark does not assign the whole
difference to that connection. The standalone MS CLI at the tested revision used four workers. Eight workers in this
trial were set by a diagnostic launcher. The standalone setting is now configurable with `--rpc-workers`.
[Create implementation](../../src/metaserver/sql/postgres_create.cc) · [SDK control call](../../src/sdk/blob_directory.cc) · [Listener](../../src/common/control_listener.cc)

An independent concurrency sweep measured PG and the load driver during the timed interval. For the
same procedure, adding sessions past eight increased the work per commit. At 32 sessions median
throughput fell 12% below the eight-session rate while p99 grew fivefold. Eight sessions produced the
highest measured throughput for this procedure on this host. A deployment with a different workload,
device or network RTT needs its own sweep.

| Concurrent direct PG sessions | Creates/s | p99 (µs) | PG cores used (of eight) |
|---:|---:|---:|---:|
| 4 | 25,011 | 645 | 2.22 |
| 8 | 49,679 | 494 | 4.77 |
| 16 | 46,718 | 953 | 6.16 |
| 32 | 43,685 | 2,492 | 6.10 |

At 16 SDK callers and eight RPC workers, the two-core SDK driver consumed 1.94 cores and generated
39,269 Creates/s. Giving the driver and the MS four separate cores each, with PG still on eight cores,
raised the median to **53,383 Creates/s** (range 49,293–56,735). The driver, MS and PG used 2.87, 1.67
and 5.34 cores respectively. Create p99 was 535 µs. Under the same 16 callers and CPU budgets, the
four-worker default reached 30,333/s with p99 of 938 µs. Changing only that worker count to eight
improved throughput by 76% and reduced p99 by 43%. Increasing to 32 callers and 16 RPC workers yielded
49,511/s with p99 of 1,255 µs. The eight-worker configuration reached the throughput range of the direct
PG control. Sixteen SDK callers replenish eight server-side SQL sessions, while the direct control uses
eight synchronous clients. Their maxima are measurements of these drivers and do not bound the PG engine.

### Foreground publication and Seal backlog

Each burst used 192 logical 4 GiB Blobs, EC_UAW 4+2, a 512 KiB stripe and 64 MiB Chunks. Each Close published
16 Groups with eight physical slots each, including two redo slots. Every run checked 3,072 Groups and
24,576 completed Seals. The MS had 32 RPC workers, eight foreground SQL connections and 128 physical RPC slots.
The table shows medians of three runs per configuration, interleaved on the same host. Whole-run Seals/s
counts from the first foreground request through the final durable confirmation.
[All 18 trials](samples/metaserver/0d0d332-single-ms-burst.csv)

This command reproduces the six-core MS and eight-core PG burst on a host with the same CPU topology.

```sh
python3 tests/benchmarks/metaserver_node_postgres.py --build build --output burst.csv \
  --workload mixed --ms-instances 1 --clients 32 --blobs 192 --stripe-kib 512 \
  --rpc-workers 32 --ms-pool-size 8 --physical-max-inflight 128 \
  --pg-shared-buffers-mib 256 --pg-max-wal-mib 1024 \
  --pg-cpus 0,2,4,6,8,10,12,14 --ms-cpus 16,18,20,22,24,26 --driver-cpus 28,30
```

| MS / PG cores available | Clients | Foreground Blobs/s | Close p99 (ms) | Foreground cores used, MS / PG | Whole-run Seals/s |
|---|---:|---:|---:|---|---:|
| 6 / 8 | 16 | 102.5 | 405 | 1.78 / 5.62 | 5,149 |
| 1 / 8 | 16 | 89.9 | 512 | 0.91 / 4.22 | 4,003 |
| 6 / 4 | 16 | 72.1 | 463 | 1.13 / 3.52 | 4,134 |
| 6 / 8 | 32 | 146.6 | 410 | 1.89 / 5.57 | 5,264 |
| 1 / 8 | 32 | 113.8 | 594 | 0.92 / 4.03 | 4,323 |
| 6 / 4 | 32 | 95.4 | 663 | 1.10 / 3.56 | 4,538 |

With 32 clients, doubling PG's CPU allocation increased foreground throughput by 54%. Increasing MS's
allocation from one to six cores with PG held at eight improved it by 29%. Independent activity samples
every 20 ms found an average of 5.61 active PG sessions during foreground work (62 samples, peak eight).
Of those, 4.44 had no reported wait event, 0.53 waited on buffer content and 0.13 on relation extension.
These observations cover the full Create/Open/Close workload. They do not attribute an individual SQL
statement's cost from CPU utilization alone.
[PG activity samples by phase](samples/metaserver/0d0d332-single-ms-pg-activity.csv)

Once the last foreground call returned, the same configuration used 0.12 MS cores and 0.87 PG cores.
Activity sampling found 0.80 active PG sessions on average (167 samples, peak two). The median remaining
backlog was 24,512 slots. During the 3.35 s drain, cumulative times were 1.29 s for claim, 0.01 s for the
simulated CS work and 1.85 s for receipts. The physical worker submits completed pages and claims new work
synchronously on a single database session. Its 128 Photon packet slots overlap CS calls. Raising that
limit alone cannot overlap two SQL transactions.
[Coordinator](../../src/metaserver/background/physical_worker.cc) · [Connection pools](../../src/metaserver/sql/store.cc)

The coordinator also yields to a full foreground SQL pool. Under continuous pressure it claims at
most 32 tickets per 250 ms. The 32-client burst saw six foreground-yield observations per trial;
the 64 Blobs/s paced run saw zero. This limit protects foreground transactions and changes the batch
mix and the backlog left at Close. Measuring a whole burst, an existing backlog and a paced stream
answers three different capacity questions. [Claim budget](../../src/metaserver/background/work_claim.cc)

### Paced 4 GiB Blob lifecycles

With the same six MS cores, eight PG cores, 32 clients and 32 RPC workers, we offered 4,096 Blobs at
64/s, using `--arrival-blobs-per-second 64 --blobs 4096`. The foreground completed 63.99 Blobs/s,
with Close p50/p99 of 7.8/101.7 ms. At the last Close, 768 of 524,288 Seals remained outstanding.
The queue emptied 0.206 s later. All 65,536 Groups and all physical confirmations passed verification.
Whole-run throughput was 8,164 Seals/s across 64.22 s, including the final drain. Foreground PG used
1.48 cores and MS used 0.39. This meets the offered nominal load in a one-minute control-plane run.
Production storage, device delays, sustained vacuum and session failover require separate measurements.

At 96 Blobs/s the physical queue grew during foreground publication. Pending Seal counts at 25%, 50% and 75% of the
scheduled arrival interval grew from 126,880 to 256,960 to 387,072. The oldest due task aged from
10.9 to 21.8 to 32.6 s. CreateBlob eventually returned `Busy` with cause `Conflict`, and the benchmark
stopped before it could verify the catalog. This failed run has no completed throughput or p99. The counts
came from three read-only snapshots of the task table. Their queries took 0.41, 0.72 and 0.98 s.

A repeat without intermediate snapshots completed all 4,096 foreground lifecycles in 42.78 s
(95.74 Blobs/s). The benchmark then tried to fetch every pending task key in a single query to count the
backlog. Its query hit the three-second deadline. An independent count after exit found 524,288 committed
tasks for the 4,096 Blobs, of which 39,040 were terminal and 485,248 still pending. This count identifies
the point reached by the stopped worker. It cannot verify final donor state or measure time to drain.

The PG logs identify 45,232 and 45,756 serialization aborts across the two runs. Pairing each error
with its statement using the PG backend PID places 94.3% of the aborts in two statements that upsert
catalog rows. In the first run these comprised 35,635 bulk UPSERTs and 7,017 point UPSERTs. Only 39
aborts occurred at the INSERT for new physical tickets. Multiple MS operations use the catalog statements.
The logs identify where PG aborted a transaction. They carry neither the conflicting keys nor the
RPC operation ID. They do not establish which operation caused the observed CreateBlob failure. The
new-name Create procedure uses a four-row INSERT.
[SQL error counts by run and statement](samples/metaserver/0d0d332-paced-sql-errors.csv)

For a third 96/s run we changed only the scratch benchmark observer. It subtracted committed Seal
receipts from issued work, polled for the existence of one pending task, and retained the final
per-Group verification. The confirmed receipt count at 25%, 50%, 75% and 100% of completed Closes was
1,056, 2,144, 3,264 and 4,384. In 42.74 s the foreground published all 524,288 tasks, leaving 519,904
pending. The worker confirmed about 103 slots/s while the foreground ran, consistent with the limit of
128 newly claimed tickets/s when foreground protection is continuously active. At 96 Blobs/s the offered
work generates 12,288 new tickets/s. The experiment localizes a backlog that starts before the last Close.
The worker recorded 800 foreground-yield observations. After the final Close it emptied the backlog
in another 43.94 s (11,833 Seals/s), using 0.20 MS cores and 1.24 PG cores. Claim, CS execution and
receipt took 21.43, 0.11 and 21.78 s respectively during that drain. All 65,536 Groups and 524,288
Seals passed verification. Close p99 was 537 ms. Whole-run throughput fell to 6,049 Seals/s over
86.67 s. The finite burst yielded 47.26 fully confirmed Blobs/s including drain. That figure does not
predict the precise threshold between the two offered rates.
[All paced trials, including interrupted attempts](samples/metaserver/0d0d332-single-ms-paced.csv)

### Claim and receipt concurrency in isolation

A diagnostic build varied the physical SQL pool of one MS service and the number of callers submitting
pages. All callers used the same service instance. Each trial first claimed 16,384 ordinary Seal tickets,
then committed first-time receipts for all slots of 2,048 Groups. Each receipt page covered 32 disjoint
Groups (256 slots). Phases ran separately, without a foreground writer or CS latency. After both phases the
test read the catalog back, checked every terminal task's generation, owner and local UID, verified all
eight donor bits and the final Group revision, and required an empty Ready queue. PG and MS each had eight
physical cores, with 512 MiB of PG shared buffers in this experiment. Each value is the median of three
interleaved trials. [Per-phase throughput, CPU, WAL and verification counts](samples/metaserver/0d0d332-single-ms-physical-sql.csv)

| Physical SQL sessions | Concurrent submitters | Claimed slots/s | Confirmed slots/s | PG cores in claim / receipt |
|---:|---:|---:|---:|---|
| 1 | 1 | 22,390 | 16,475 | 0.78 / 0.79 |
| 1 | 4 | 22,309 | 16,439 | 0.78 / 0.80 |
| 4 | 4 | 62,369 | 61,685 | 2.59 / 3.14 |
| 8 | 8 | 72,472 | 108,798 | 3.61 / 6.17 |

Four callers sharing one connection produced essentially the same throughput as one caller. With four
connections the same receipt transaction sustained 3.74 times the baseline. The highest measured rate
establishes what this PG host can process for independent, full pages through the service. Real batches can
touch the same Group, run while writers publish new work and compete for IO and CPU. The isolated phases
exclude coordinator scheduling and use leases long enough to avoid reclaims during the experiment.
[Receipt validation and donor updates](../../src/metaserver/unit_receipts.cc)

Holding eight submitters and eight sessions fixed and varying **only PG CPU** gave 20,085, 38,800, 69,811
and 108,798 confirmed slots/s at one, two, four and eight PG cores. PG used 0.95, 1.96, 3.70 and 6.17
cores respectively. This separates the single-session limit from the PG compute cost once enough
independent transactions are outstanding. Short trials on tmpfs do not establish a sustained device-backed
rate or the maximum capacity of this PG primary.

<a id="seal-id-range"></a>

## Receipt ID bounds and their dependence on worker count

A separate experiment on 2026-12-01 compared the three-table implementation `89614ae` with `8123383`, which adds the minimum and maximum requested ticket ID to the PostgreSQL prefetch and completion predicates. Both builds retain exact array membership, namespace scope and existing lock order. Fresh burst pairs used the same PG, CPU split, 16 clients and 192 logical 4 GiB Blobs as the task-family comparison below. Every successful trial verified 24,576 durable Seals. One additional four-MS run on `89614ae` returned `CreateBlob Busy/Conflict` before verification. Its repeat succeeded. The comparisons below use medians from this series alone. [All trials](samples/metaserver/8123383-seal-id-range.csv)

| MS instances | Successful pairs | Foreground Blobs/s, original → bounded | Close p99, ms | Whole-run Seals/s | Drain Seals/s | Drain receipt time, s |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 3 | 98.5 → 103.0 | 391 → 329 | 5,517 → 6,100 | 10,511 → 11,712 | 1.320 → 0.897 |
| 2 | 5 | 90.5 → 84.4 | 549 → 570 | 7,439 → 6,821 | 21,903 → 20,543 | 0.979 → 1.343 |
| 4 | 5 | 81.1 → 81.2 | 593 → 671 | 10,084 → 10,089 | 32,618 → 35,433 | 0.061 → 0.103 |

We sampled executed PG plans for receipt batches returning at least 128 tickets. With one MS, 14 sampled ticket SELECTs per revision used the primary index. Median rows discarded by the filter fell from 24,320 to zero, shared-buffer hits from 3,810 to 777 and execution time from 5.745 ms to 0.609 ms. This explains the single-coordinator drain improvement.

With two MS instances, receipts can mix tickets from different reserved ID ranges. A separate diagnostic pair used three CPU cores. We grouped its SELECT plans by the ratio of the inclusive numeric ID span to the number of requested IDs. Bounded queries in the dense group (six samples, median ratio 3.2) discarded zero rows and took 0.626 ms. In the wide group (eight samples, median ratio 3,862), they discarded 10,032 rows and took 4.573 ms. The original query discarded zero rows and took about 1.2 ms in both groups (eight dense and seven wide samples). The samples establish that both plan shapes occur. They do not estimate their frequency in production. The three-core diagnostics are excluded from the throughput table.

For deployments with multiple MS workers, the original query remains the better default in these trials. A follow-up can apply scalar bounds selectively when the IDs are clustered. The four-MS case changed total throughput by only 0.05% and increased Close p99 by 13.2%. Its final backlog was only 1,536 → 1,664 tickets, so its brief drain rate is sensitive to the sampling boundary.

<a id="task-family-catalog"></a>

## Indexed task families, Close and reclamation

On 2026-12-01, we compared main `e735698` with `89614ae`. The candidate stores physical Chunk work, catalog maintenance and metadata GC in three indexed task tables. It also reserves the operation receipt at entry to a new Close transaction and batches retirement of referenced Groups. One MS completed 106.6 Blob lifecycles/s, up from 72.7/s. Foreground Close p99 fell from 786 to 353 ms. One physical coordinator still took longer to drain an existing backlog. [Measurements for every run](samples/metaserver/89614ae-task-families.csv)

Each burst issued 192 logical 4 GiB Blobs from 16 clients. Each Blob published sixteen EC_UAW 4+2 Groups with two redo units per Group, 64 MiB Chunks and 512 KiB stripes. Each successful run checked 3,072 Groups and 24,576 durable Seal confirmations. Real RS and MS control paths served 128 simulated disks on eight nodes. The simulated disks replied immediately. Clang 16 and libc++ release builds ran on one Xeon Platinum 8582C host with 16 physical cores exposed. A fresh PostgreSQL 15.19 primary on tmpfs used eight cores, 256 MiB shared buffers, fsync, synchronous commit and full-page writes. Independent MS listeners and schedulers shared six cores and one host process. The driver had two cores. Each MS allowed 32 foreground RPC workers, eight foreground SQL connections and physical depth 128. [Node benchmark](../../tests/benchmarks/metaserver_node_postgres.py)

Each cell below is the median of three completed trials per revision, with interleaved run order. One additional baseline two-MS trial returned `Busy/Conflict` from CreateBlob and ended before verification, and its repeat succeeded. Foreground throughput covers Create, Open, Group publication and Close. Whole-run throughput includes the time until all physical decisions are durable.

| MS instances | Foreground Blobs/s, main → candidate | Close p99, ms | Durable Seals/s, whole run | Whole-run change |
|---:|---:|---:|---:|---:|
| 1 | 72.7 → 106.6 | 786 → 353 | 4,851 → 5,192 | +7.0% |
| 2 | 70.9 → 94.8 | 963 → 474 | 6,201 → 7,859 | +26.7% |
| 4 | 65.4 → 83.5 | 1,185 → 604 | 8,163 → 10,482 | +28.4% |

With one MS the median foreground CPU time fell from 5.45 to 3.32 CPU-seconds for MS and from 14.06 to 10.04 for PG. Trial WAL fell from 459 to 247 MiB. At the end of each fresh run, MS tables occupied 229 → 113 MiB and MS indexes occupied 74 → 43 MiB. These sizes include short-lived tuple versions left by the trial. WAL covers the private primary between MS startup and the end of verification, including RS database activity. Production sizing also needs sustained traffic, vacuum and storage-device measurements.

**Single-MS drain.** The final foreground reply left 24,384 → 24,480 outstanding Seals. Drain throughput fell from 9,843 to 8,775 Seals/s (−10.9%). Cumulative claim time fell from 1.35 to 1.04 s while receipt processing grew from 0.97 to 1.66 s. Committing the candidate's receipts is the first target for profiling a long one-MS backlog. Two MS instances improved drain throughput from 22,661 to 24,225 Seals/s. Four instances had already finished most work before the last foreground reply. Their remaining drain lasted only 47 ms on the candidate. The four-MS burst exceeds 8,192 Seals/s, but a paced endurance run with real disks is still needed to establish sustained capacity at that rate.

**Seal receipt SQL.** A separate six-CPU trace ran each revision once with 12 clients, 96 Blobs and 12,288 Seals. Each successful receipt batch used eight SQL statements on both revisions. Cumulative PostgreSQL execution time for locking the tickets rose from 44 to 163 ms. The two statements that finalize tickets and update Groups took 220 and 308 ms in total. A second pair sampled execution plans on the same workload. In 12 of 16 candidate ticket reads and 14 of 18 terminal updates, PostgreSQL scanned the primary index by namespace and then filtered the requested ticket IDs. These 256-ticket batches discarded up to 12,032 unrelated rows apiece. The sampled paths used no sequential scans. These cumulative times locate a cost within the six-CPU test. The throughput medians above come from the separate uninstrumented runs. [Receipt measurements and plan counts](samples/metaserver/89614ae-seal-receipt-profile.csv)

**What improved Close.** Four additional interleaved pairs compared `e814198` with the same binary sources plus only the early Close receipt reservation from `89614ae`. One MS improved from 68.6 to 101.4 foreground Blobs/s and Close p99 from 795 to 434 ms. PG consumed 15.78 → 10.40 foreground CPU-seconds. A separate instrumented 96-Blob pair recorded 1,393 → 849 PostgreSQL serialization errors across the primary and 1,428 → 870 executions of the physical task bulk INSERT. Repeated transactions can write 128 task rows per Blob before aborting. Reserving the operation early saves work even when competing operations use distinct IDs. Both arms use the same fixed-shape array binding for task inserts. [Close service](../../src/metaserver/service.cc) · [Physical SQL](../../src/metaserver/sql/physical_tasks.cc)

**Correctness gates.** Both measured implementations passed the complete 72-case Clang/libc++ suite with PostgreSQL and all five local CI chaos suites. Each cluster run used a real RS, two MS processes, seven SPDK AIO disks and the public SDK, and passed all 19 fault scenarios. The installed C and C++ SDK examples also passed. Focused PostgreSQL regressions exercise lost commit replies, conflicting replays and partial physical receipts. The bounded-query version additionally checks that acknowledging the first and third tickets leaves the middle ticket and its donor pending. [PostgreSQL regressions](../../tests/ut/postgres_metastore_test.cc) · [GC regressions](../../tests/ut/metadata_gc_test.cc)

### Truncate, physical Delete and metadata GC

A second benchmark called the production MS service against PG and verified physical Delete on simulated replica disks. It seeded 96 closed single-Group Replica3 Blobs, completed all 288 Seals before timing, then truncated each Blob to zero and deleted it. One foreground caller and one worker drove each stage. The fixture uses 16 KiB unit capacity and 4 KiB of simulated data per Group. Wall times below include the database check for outstanding work after each worker slice. They exclude fixture setup and production scheduler wake intervals. Final verification checks the absence of the mock units, Groups, Blobs, physical mappings, task records and ownership markers. [Service benchmark](../../tests/benchmarks/metaserver_postgres_bench.cc) · [Per-phase trials](samples/metaserver/89614ae-task-reclamation.csv)

| Operation | Items per trial | Main median, s | Candidate median, s |
|---|---:|---:|---:|
| TruncateBlob to zero | 96 Blobs | 0.434 | 0.249 |
| Retire detached Groups | 96 Groups | 0.301 | 0.285 |
| Claim, apply and confirm physical Delete | 288 units | 0.945 | 1.125 |
| Collect Group metadata | 96 Groups | 0.935 | 0.618 |
| DeleteBlob | 96 Blobs | 0.303 | 0.348 |
| Reclaim empty prefixes | 96 Blobs | 0.668 | 0.670 |
| Collect Blob metadata | 96 Blobs | 0.706 | 0.518 |
| Total measured wall time per trial | 96 Blobs | 4.170 | 3.832 |

The total is the median of the seven-stage sums. Individual medians can come from different trials. Physical Delete took 19% longer even though the full pipeline finished 8.1% sooner. The three physical Delete timings ranged from 0.888–0.952 s on main and 1.054–1.202 s on the candidate. The claim and success receipt both take the general ticket upsert path for Delete. Each of the 288 unit receipts still commits separately and updates its Group. Separate claim and receipt SQL timings are needed to attribute the slowdown. The individual DeleteBlob times overlap across revisions.

**Why physical Delete slowed down.** Three additional interleaved pairs enabled PostgreSQL protocol-duration logging on three dedicated cores. We matched complete receipt transactions between the end of detached Group retirement and the end of physical Delete. All six trials committed 288 single-ticket receipts, each with a savepoint. The candidate issued 10 SQL statements per receipt, down from 11, and changed two data rows per receipt, down from three. Across the 288 receipts, median cumulative PG parse, bind and execution time increased from 167 to 273 ms. For data mutations alone, median parse time rose from 15.5 to 41.0 ms, bind from 14.2 to 28.2 ms, and execution from 24.0 to 53.8 ms. The candidate used the 19-parameter bulk task UPSERT for each one-row receipt, consuming 33.1 ms in parse, 22.6 ms in bind and 43.5 ms in execution. The instrumented Delete stage took 0.680 → 0.806 s. The PG figures cover reported protocol stages and do not identify the remaining client or transport cost. A narrow completion UPDATE can be tested with the same receipt-generation, target identity and Group checks in the transaction. [Delete receipt profiles](samples/metaserver/89614ae-delete-receipt-profile.csv) · [Work acknowledgement](../../src/metaserver/maintenance.cc)

To isolate Group retirement we also compared `af7db1b` and `e814198` with three trials per arm. With one Group per Blob, retiring 96 Groups took 0.337 → 0.353 s. With **16 Groups per Blob**, retiring 192 Groups across 12 Blobs took **0.462 → 0.339 s** (−26.6%). The complete seven-stage pipeline took 2.319 → 2.195 s (−5.3%). The multi-Group runs used three dedicated physical cores shared by the single caller and its PG instance, with other validation work on separate cores. The benchmark retains both geometries through `--workload reclaim` and `--workload reclaim_groups`. [All reclamation trials](samples/metaserver/89614ae-task-reclamation.csv)

<a id="prepared-kv-claim"></a>

## Three-parameter catalog writes and the cost of a work claim

On 2026-12-01, one real MS and RS used PostgreSQL 15.19 on tmpfs, with fsync, synchronous commit and full-page writes enabled. PG had eight physical cores and 256 MiB of shared buffers, MS had six cores, and the load driver had two. The release build used Clang 16 and libc++. Sixteen callers exercised Create, Open, Group publication and Close for 4 GiB Blobs, each with sixteen 4+2 UAW Groups, two redo Chunks per Group, 64 MiB physical Chunks and a 512 KiB stripe. The test simulates data writes and immediate CS replies on 128 disks across eight nodes. It verifies 128 physical Seal confirmations per Blob from the catalog. MS had 32 foreground RPC workers, eight foreground SQL connections, one physical-work SQL connection and 128 physical RPC lanes. [Benchmark harness](../../tests/benchmarks/metaserver_node_postgres.py) · [Workload](../../tests/benchmarks/metaserver_node_bench.cc)

Baseline `711e831` built a variable-length VALUES statement with three parameters per row. The candidate on `f79e271` prepares the INSERT and UPSERT forms on each physical PG connection and binds the namespace, binary key array and binary value array once per batch. Confirmed catalog batch writes retain their plans across checkout. A generic transaction or rollback resets that backend. The comparison includes array binding, named preparation and the narrower reset together. [SQL adapter](../../src/metaserver/sql/store.cc) · [PG session](../../src/metastore/postgres/session.cc)

Two independent series each ran five alternating burst pairs, with 256 Blobs and 32,768 verified physical confirmations in every run. The first series preceded a change to the one-time construction of the immutable statement descriptors. The repeat used the final release build. Each cell is the median of five runs of the same build. The foreground interval ends at the last foreground reply. The whole-run interval includes the final backlog. The drain interval counts only tickets outstanding at that reply.

| Burst metric | First series, baseline → candidate | Repeat baseline | Repeat prepared | Repeat change |
|---|---:|---:|---:|---:|
| Foreground Blob lifecycles/s | 63.18 → 75.81 | 63.72 | 76.04 | +19.3% |
| Confirmed Seals/s, whole run | 4,410 → 5,077 | 4,471 | 5,067 | +13.3% |
| Confirmed Seals/s, drain only | 10,242 → 11,460 | 10,487 | 11,357 | +8.3% |
| Close p99, ms | 803 → 616 | 731 | 620 | −15.3% |

At a fixed arrival rate of 64 Blobs/s for 16 seconds, the first series completed three of three baseline runs and two of three candidate runs. The repeat completed one of three baseline runs and all three prepared runs. Each successful paced run verified 131,072 Seals. Prepared whole-run rates ranged from 8,132 to 8,173 Seals/s across both series. The three unsuccessful runs returned `Busy/Conflict` from CreateBlob and the harness stopped. PG logged serialization failures (`40001`). There is no verified throughput for these runs. The 8,192/s sustained target still needs longer runs measuring foreground error rate and overdue backlog alongside throughput. [All paired trials, including failures](samples/metaserver/f79e271-prepared-kv.csv)

### Where claim time goes

Three separate diagnostic runs alternated candidate, baseline and candidate. PG logged protocol stages for the physical worker connection. Select a committed transaction containing the ordered Ready range and a bulk lease write, then count only transactions completely inside the post-foreground drain. This yields 258 nonempty, warm candidate claims and 128 baseline claims. All 258 hot candidate pages used nine acknowledged exchanges. A cold candidate page observed in each foreground interval used ten. Empty pages used six on both revisions. The baseline used ten for every nonempty page, including the reset after COMMIT. [Exchange counts](samples/metaserver/f79e271-claim-exchanges.csv)

| SQL family | Baseline PG ms/page | Prepared PG ms/page | Share of prepared PG time |
|---|---:|---:|---:|
| Write Work generations and new Ready keys | 5.29 | 4.07 | 45.8% |
| Lock and read the due Ready range | 1.70 | 1.99 | 22.4% |
| Lock and read Work | 0.98 | 1.05 | 11.8% |
| Delete old Ready keys | 0.80 | 0.86 | 9.6% |
| Lock and read distinct Groups | 0.32 | 0.38 | 4.2% |
| Begin, guards, commit and any reset | 0.50 | 0.55 | 6.2% |
| **Total PG parse + bind + execute** | **9.60** | **8.90** | **100%** |

PG message timestamps span 12.85 ms per baseline page and 12.26 ms per candidate page. The table uses the sum of PG Parse, Bind and Execute time as its denominator. Inter-command waits, MS decoding and scheduling gaps fall outside those stage sums. Statement logging adds overhead. Neither the table nor unpaced throughput isolates the cost of one network wait. During the uninstrumented burst drain, the candidate used a median 0.82 PG cores and 0.21 MS cores. One coordinator still processes one SQL page at a time. These measurements do not establish a saturated PG primary. [Raw PG stage durations](samples/metaserver/f79e271-claim-stages.csv) · [Claim sequence and proposed experiments](../discussion/metaserver-background-work.md#claiming-one-ready-page-on-postgresql)

<a id="postgres-prepared-physical"></a>

## Single-MS prepared statements and fixed-shape catalog writes

On 2026-12-01, baseline `711e831` and experimental branch `perf/ms-pg-prepared-statements` at `f3e9a5b` used one MS, one RS and PostgreSQL 15.19. PGDATA and WAL occupied tmpfs with fsync, synchronous commit and full-page writes enabled. Clang 16 and libc++ release binaries used disjoint CPU sets for PG (eight physical cores), MS (six) and clients (two). Each process and database started fresh for each trial. There were 16 callers, 32 foreground MS RPC workers, eight foreground PG connections, one physical PG connection and a physical RPC depth of 128. The CS fixture returned immediate proofs for 128 disks on eight nodes. All rates below describe metadata and confirmations. [Harness](../../tests/benchmarks/metaserver_node_postgres.py)

The seven-mode sweep and protocol timings used the experiment working tree before the final commit added the independent `arrays-reset` mode and tightened cleanup after explicit rollback. The successful catalog commit paths in those modes are the same. The independent array-only comparison below and the final native PostgreSQL tests used `f3e9a5b`.

Each burst published 256 logical 4 GiB EC_UAW 4+2 Blobs with 512 KiB stripes, sixteen Groups per Blob and two redo slots per Group. Each successful trial verified 4,096 Groups and all 32,768 durable Seal decisions. The following columns are medians of five trials per configuration in rotating order. The whole-run rate is measured from the first request through the last durable confirmation. Drain throughput counts only outstanding tickets after the last foreground reply.

| SQL and connection policy | Foreground Blobs/s | Durable Seals/s, whole run | Seals/s, drain | Close p99 (ms) |
|---|---:|---:|---:|---:|
| Main, unnamed statements and normal pool reset | 65.1 | 4,420 | 10,270 | 734 |
| Named statements with normal pool reset | 62.7 | 4,235 | 9,495 | 803 |
| Retain a successfully committed catalog session | 63.8 | 4,462 | 10,659 | 790 |
| Retain session and cache numbered SQL text on the client | 62.9 | 4,406 | 10,355 | 805 |
| Retain session and reuse named statements in PG | 66.6 | 4,798 | 11,922 | 780 |
| Retain session and use fixed-shape array writes, unnamed | 73.1 | 4,960 | 11,227 | 658 |
| Retain session and combine array writes with named statements | 72.2 | 5,006 | 11,778 | 723 |

Production already caches a number of SQL templates by dialect. Its PostgreSQL driver numbers the parameters and sends an unnamed extended-protocol query per invocation. The named trial uses a bounded, per-connection plan cache, verifies parameter types, prepares cold statements and reuses confirmed names. A normal pool return executes `DISCARD ALL`, which drops those names. An eligible experimental lease contains only MS transaction-local catalog operations. Generic leases and unsuccessful transactions retain the normal reset. The single-command autocommit `CALL` for CreateBlob is unchanged in every arm. Named execution reduces repetitive parse and bind work. Lock acquisition, WAL, COMMIT and the wait for each SQL reply still apply. PostgreSQL chooses between custom and generic plans on its own. [Mainline PostgreSQL driver](../../src/metastore/postgres/session.cc) · [PostgreSQL PREPARE](https://www.postgresql.org/docs/15/sql-prepare.html) · [PostgreSQL DISCARD](https://www.postgresql.org/docs/15/sql-discard.html)

The batch write uses one namespace and two binary `bytea[]` parameters holding keys and encoded row bodies. Every batch size executes the same `INSERT ... SELECT ... FROM unnest(...)` with the original conflict rule and transaction. A 256-row write takes three parameters in place of 768. With session reuse held constant, fixed-shape writes increased whole-run throughput by 11.2% and foreground throughput by 14.6%. The five paired rounds improved on both metrics. Adding named execution to the fixed-shape arm changed median whole-run throughput by a further 0.9%. With the original variable-size SQL and the same session policy, named execution improved whole-run throughput by 7.5% and drain throughput by 11.9%. [Per-trial results including failures](samples/metaserver/f3e9a5b-prepared-trials.csv) · [Array functions](https://www.postgresql.org/docs/15/functions-array.html)

A second, independent A/B kept the original pool reset and unnamed queries in both arms. Five alternating paired burst trials isolated the change to batch writes. Foreground throughput and whole-run completions improved in every pair. Drain-only throughput changed little. This is the smallest candidate for review. [Paired samples](samples/metaserver/f3e9a5b-arrays-reset.csv)

| Same session-reset policy | Foreground Blobs/s | Whole-run Seals/s | Drain Seals/s | Close p99 (ms) |
|---|---:|---:|---:|---:|
| Main | 64.8 | 4,486 | 10,655 | 811 |
| Fixed-shape array writes | 74.7 | 4,904 | 10,738 | 612 |
| Median change | +15.2% | +9.3% | +0.8% | −24.6% |

**Workload sensitivity.** Three phase-separated trials per mode used 512 Blobs and two Groups per Blob, verifying 8,192 decisions each. Median Close throughput was 461/s on main, 618/s with named statements, 500/s with arrays and 622/s with both. In a separate fixed-arrival test, each successful run offered 64 four-GiB Blobs/s for 16 seconds and verified all 131,072 decisions. Main completed two out of three runs. Its third returned `Busy` with cause `Conflict` at CreateBlob and produced no verified throughput. The combined arm completed all three, with a median of 64.02 foreground Blobs/s, 7,606 durable Seals/s including drain and 58 ms Close p99. The two successful main runs reached 8,105 and 6,339 durable Seals/s. A short offered rate and a final backlog cannot establish sustained capacity at the 8,192/s target.

In the independent array-only comparison, main completed all three fixed-rate runs. One left 124,128 of 131,072 tickets at the last foreground reply and drained to a whole-run rate of 3,926/s. The fixed-shape candidate verified 8,162 and 8,112 durable Seals/s with 256 and 384 tickets remaining at the last reply. The other candidate run (round two) returned `Busy/Conflict` from CreateBlob. Both failing samples across the two sweeps recorded PG serialization errors (`40001`). The pressure policy admits at most 32 new tickets per 250 ms while the foreground pool stays saturated, or 128 tickets/s during that state. The sweep did not measure the fraction of each run spent in the pressure state. Capture that duration, overdue queue age and foreground latency together in a longer run before changing the quota. [Admission policy](../../src/metaserver/background/work_claim.cc) · [Array-only results](samples/metaserver/f3e9a5b-arrays-reset.csv)

**Where a single MS waits.** We collected PostgreSQL parse, bind and execution durations for the physical coordinator's backend during a separate post-foreground drain. Foreground sessions, observer queries and unrelated PG processes are excluded from these duration sums. The phase is bounded by benchmark events. Logging overhead and unmeasured work between PG stages affect this diagnostic. In the uninstrumented five-round burst the main physical drain used a median of 0.84 total PG cores and 0.20 MS cores, versus 5.78 PG cores while the foreground was active.

| Profiled backend | Remaining tickets | Drain wall (s) | PG parse + bind (s) | PG execute (s) | Share of wall in reported PG stages |
|---|---:|---:|---:|---:|---:|
| Main, first run | 32,416 | 3.332 | 0.498 | 1.676 | 65.2% |
| Named + array | 32,480 | 3.006 | 0.079 | 1.709 | 59.5% |
| Named, variable-size writes | 32,416 | 2.914 | 0.087 | 1.704 | 61.5% |
| Main, repeat | 32,416 | 3.387 | 0.512 | 1.705 | 65.5% |

Repeated parsing is measurable. Even after removing most of it, execution takes about 1.7 s per drain. Catalog UPSERTs account for 57.1–57.5% of total reported PG time in the two baseline profiles, the due scan 11.7–11.9% and deleting Ready entries 9.4–9.5%. The residual wall time includes libpq, local scheduling, encoding, socket and logging gaps. The single coordinator serializes its claim and proof transactions. Earlier shared-catalog trials with four coordinators on this primary reached 32,177 drain Seals/s. The primary's capacity with this workload exceeds the one-MS drain rate. Establishing its ceiling requires independently scaling SQL work on one MS while monitoring PG CPU, waits, WAL and foreground tail latency. [Backend timings](samples/metaserver/f3e9a5b-physical-timings.csv) · [Per-command protocol timings](samples/metaserver/f3e9a5b-physical-protocol.csv) · [Shared-catalog control](#postgres-ms-attribution) · [Task transaction commands and proposed reductions](../discussion/metaserver-background-work.md#postgresql-commands-for-an-ordinary-seal)

To reproduce a mode on the experimental branch, use a fresh output filename for each run and the release build from that revision. Omit the environment variable on the baseline revision. Replace the example CPU IDs with one hardware thread per physical core on the test machine.

```sh
KYTE_TEST_PG_DATA_ROOT=/dev/shm KYTE_BENCH_PG_STATEMENTS=prepared-arrays \
  python3 tests/benchmarks/metaserver_node_postgres.py --build build --output ms-prepared-arrays.csv \
  --workload mixed --ms-instances 1 --clients 16 --blobs 256 --stripe-kib 512 --rpc-workers 32 \
  --ms-pool-size 8 --physical-max-inflight 128 --pg-shared-buffers-mib 256 --pg-max-wal-mib 1024 \
  --pg-cpus 0,2,4,6,8,10,12,14 --ms-cpus 16,18,20,22,24,26 --driver-cpus 28,30 --rounds 1
```

The experimental values are `reuse`, `text`, `prepared`, `prepared-reset`, `arrays`, `arrays-reset` and `prepared-arrays`. Use `--workload phases --blobs 512` for separate API phases or `--blobs 1024 --arrival-blobs-per-second 64` for the fixed-rate workload.

Across the two sweeps, 73 of 75 timed trials verified every expected receipt, 2,932,736 confirmations in total. The two failed offered-load runs have empty rate fields in the published samples. Smoke tests and instrumented command traces are outside this count. The experimental native PostgreSQL unit case also covers reuse after checkout, cleanup after rollback and reconnect, parameter type changes, binary array contents, atomic rollback on a key collision, and two workers confirming the same Group. Inspect the candidate with `git show f3e9a5b:tests/ut/postgres_metastore_test.cc`. Clang/libc++ verification passed all 72 unified cases and all five chaos suites, including 90 MS trials and 19 real-process cluster scenarios. The installed C and C++ Blob examples also passed.

<a id="postgres-ms-attribution"></a>

## PostgreSQL and MS bottlenecks with explicit physical depth

On 2026-12-01, revision `67440d4` ran with Clang 16 and libc++ on a 32-vCPU Linux VM with 16 physical cores. A real MS listener and RS used a private PostgreSQL 15.19 primary. PGDATA and WAL were on tmpfs, with 256 MiB of shared buffers, a 1 GiB WAL target, fsync, full-page writes and synchronous commit. One hardware thread per physical core gave PG, MS and the loopback clients disjoint sets of eight, six and two cores. The benchmark applies the client affinity after the service threads start. MS CPU excludes the load and observation threads. PG CPU includes its backends. One core means one CPU-second per wall second.

Each mixed trial used 16 callers, 32 foreground RPC workers, eight foreground PG connections and a depth of 128 unless the table specifies an override. It published 256 logical 4 GiB EC_UAW 4+2 Blobs with 512 KiB stripes, sixteen Groups per Blob, 64 MiB physical units and two additional redo units per Group. The CS adapter represented 128 disks on eight nodes and acknowledged valid physical ends. Every mixed trial in the table verified 4,096 Groups and 32,768 committed Seal receipts. The measurements cover metadata operations and physical confirmations. The Blob data path was simulated.

| Controlled change | Foreground Blobs/s | Close p99 (ms) | Durable Seals/s including foreground and drain | PG cores during foreground | MS cores during foreground |
|---|---:|---:|---:|---:|---:|
| PG 8 cores, MS 6 cores | 64.86 | 767 | 4,543 | 5.78 | 1.82 |
| PG 4 cores | 49.56 | 866 | 3,874 | 3.57 | 1.12 |
| PG 1 core | 12.19 | 4,043 | 1,334 | 0.99 | 0.39 |
| MS 1 core | 53.85 | 936 | 3,591 | 4.40 | 0.93 |
| Physical depth 256 | 64.62 | 804 | 4,335 | 5.84 | 1.77 |
| Foreground PG pool 16 | 55.00 | 1,084 | 3,876 | 6.64 | 2.28 |
| Simulated CS response latency 20 ms per packet | 63.36 | 739 | 4,323 | 5.82 | 1.80 |

Each entry is the median of three fresh trials. Run order changed each round. The mixed frontend was much more sensitive to PG cores than to MS cores. Moving eight to sixteen PG connections increased CPU consumption and tail latency at this offered concurrency. In phased trials with 512 Blobs and two Groups each, independent CreateBlob reached 6,356/s on the baseline, 4,596/s with one PG core and 3,719/s with one MS core. OpenWrite reached 1,619/s, 315/s and 1,136/s respectively. The phased Close rates were 471/s, 70/s and 360/s. These phased calls publish two Groups per Blob. The mixed workload publishes sixteen at Close. [Per-trial CPU, latency and drain samples](samples/metaserver/67440d4-postgres-attribution.csv)

Once foreground requests finished, the baseline cleared its pending queue at 10,742 confirmations/s using 0.21 MS cores and 0.86 PG cores. The coordinator spent 92.8% of the drain interval in claim and receipt handling, which includes service-side encoding, SQL round trips, database work and logging. The two stages share one SQL connection and run consecutively. With PG restricted to one core, the pure drain still delivered 10,004/s even though the complete workload fell to 1,334/s. This singles out serial catalog work on the background path. Increasing Photon depth to 256 gave no throughput improvement. [Coordinator loop](../../src/metaserver/background/physical_worker.cc) · [Physical SQL pool](../../src/metaserver/sql/store.cc)

An additional baseline run enabled `pg_stat_statements` and sampled the database before traffic, at the last foreground reply and when the queue drained. During the foreground interval, bulk INSERTs into `ms_records` consumed 84.4% of cumulative statement execution time and generated 95.8% of the 560 MiB of statement-attributed WAL. Bulk UPSERTs accounted for a further 8.3% of execution time. These totals include concurrent transactions and work later rolled back. During the drain, bulk UPSERTs consumed 45.9%, batch key lookups 12.7% and range reads including row bodies 11.5%. A further 20.9% was in key-only range reads, which includes benchmark backlog observation. [Statement timings and WAL](samples/metaserver/67440d4-postgres-statements.csv)

**Shared catalog.** At `5607d34`, one, two or four MS service instances shared one RS, one PG database, one namespace and the same Ready index. Each had its own listener, registration, coordinator and physical SQL connection. All lived in one instrumented process. We kept the aggregate foreground pools at 32 RPC workers and eight SQL connections and the aggregate physical depth at 128. The same 16 clients drove 512 Blobs per burst. Each trial verified 8,192 Groups, all 65,536 physical confirmations and attribution to the instances that committed them. Results are medians of three trials in rotated order.

| MS instances | Physical depth per MS | Foreground Blobs/s | Close p99 (ms) | Durable Seals/s including foreground and drain | Seals/s during drain | PG cores during drain |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 128 | 63.9 | 749 | 4,468 | 10,937 | 0.94 |
| 2 | 64 | 95.6 | 534 | 7,095 | 18,003 | 1.56 |
| 4 | 32 | 114.4 | 560 | 9,761 | 32,177 | 2.71 |

The four coordinators each committed 20–28% of the decisions and achieved 2.18 times the single-instance completion rate on the same primary. Splitting the services also splits their foreground pools and admission state. The drain-only columns isolate the period after the last client reply. In a separate control, two OS processes with independent catalogs on the same PG primary achieved 8,655 confirmations/s in aggregate against 4,403/s for one process handling the same total work. [Shared-namespace samples](samples/metaserver/5607d34-shared-namespace.csv) · [Independent-catalog control](samples/metaserver/67440d4-shared-primary.csv)

At a fixed arrival rate of 64 Blobs/s (8,192 Seal decisions/s), each trial offered 1,024 Blobs over 16 seconds. A single MS delivered a median of 63.87 foreground Blobs/s and 8,130 durable confirmations/s including the final drain. Four MS instances delivered 63.92 and 8,152 respectively. Median Close p99 fell from 568 to 176 ms. The four-instance backlog at the last foreground reply ranged from 496 to 3,651 decisions. Every trial drained and verified all 131,072 decisions. The fixed rate limits the observed throughput. Longer persistent-device runs are needed for sustained capacity and tail latency. [Fixed-arrival samples](samples/metaserver/5607d34-paced-shared-namespace.csv)

**Disk-backed control.** At an offered 12 Blobs/s, tmpfs and ext4 both completed all 16,384 decisions per trial. Median Close p99 was 14.6 ms on tmpfs and 15.9 ms on ext4. Three unpaced ext4 runs stopped on CreateBlob. A fourth reproduced `Busy` with cause `Conflict`, with PostgreSQL reporting serialization failures (`40001`) during the run. A failed burst has no verified disk-backed throughput. The tmpfs results measure a real PostgreSQL engine with memory-backed files and omit persistent-device flush latency. [Storage trials and returned status](samples/metaserver/5607d34-postgres-storage.csv)

Reproduce the baseline on a host with the example CPU topology. Select one hardware thread per core and run each configuration against a fresh database.

```sh
KYTE_TEST_PG_DATA_ROOT=/dev/shm python3 tests/benchmarks/metaserver_node_postgres.py \
  --build build --output ms-pg-cpu.csv --workload mixed --clients 16 --blobs 256 \
  --stripe-kib 512 --rpc-workers 32 --ms-pool-size 8 --physical-max-inflight 128 \
  --pg-shared-buffers-mib 256 --pg-max-wal-mib 1024 --pg-cpus 0,2,4,6,8,10,12,14 \
  --ms-cpus 16,18,20,22,24,26 --driver-cpus 28,30 --rounds 3
```

For the four-instance shared-catalog trial, use `--ms-instances 4 --rpc-workers 8 --ms-pool-size 2 --physical-max-inflight 32 --blobs 512` with the same topology.
For the fixed-arrival trial, use `--blobs 1024 --arrival-blobs-per-second 64`.

<a id="physical-memory-sizing"></a>

## Automatic physical depth by MS memory budget

This historical experiment used the automatic memory option on `cebef77`. On current builds set the packet depth explicitly with `--physical-max-inflight`. The reproduction commands in this section target the measured revision.

On 2026-12-01, revision `cebef77` ran on a Linux VM with 32 logical CPUs, Clang 16 and libc++. Each trial started one RS, one MS listener and a private PostgreSQL 15.19 primary on tmpfs with 32 MiB shared buffers, a 128 MiB WAL target and synchronous commits. The disk adapter represented 128 disks on eight nodes and waited 20 ms per physical packet. Sixteen clients drove 128 unpaced 4 GiB EC_UAW 4+2 Blob lifecycles each trial, with 64 MiB physical units, 512 KiB stripes, 32 foreground workers and eight foreground PG connections. The operator set only the MS memory estimate. The driver verified all 2,048 Groups and 16,384 durable Seal decisions per trial.

| Per-MS estimate | Automatic / observed peak packets | Durable Seals/s | Foreground Blobs/s | Close p99 (ms) | MS cores | PG cores |
|---:|---:|---:|---:|---:|---:|---:|
| 512 MiB | 8 / 8 | 761 | 62.5 | 691.8 | 0.26 | 0.75 |
| 2 GiB | 32 / 32 | 2,193 | 65.2 | 701.6 | 0.63 | 1.77 |
| 8 GiB | 128 / 128 | 4,165 | 60.7 | 840.7 | 1.15 | 3.32 |

Each column reports the median of three trials with rotated run order. The effective limit matched the observed peak in all nine runs. Increasing the budget from 2 to 8 GiB nearly doubled the physical completion rate and raised foreground Close p99 by 139 ms under this burst. The disk adapter measures scheduler and catalog performance. The 32 MiB per-slot sizing allowance accounts for potential allocations on real disk connections. [Per-trial samples](samples/metaserver/cebef77-physical-memory.csv) · [Operational sizing guide](../publish/metaserver.md#sizing-the-physical-worker)

A separate test ran four ChunkServer processes on file-backed SPDK AIO devices and paused one replica of a three-replica Blob before Close. At 64 MiB (depth one), the two healthy Seal receipts reached PostgreSQL in 2,536 ms. The stalled packet occupied the only slot until its 2.5 s timeout. At 128 MiB (depth two), the healthy receipts took 114 ms. After the paused process resumed, its own receipt took 141 ms and 12 ms respectively. Both runs read back the original 4,096 bytes, stayed within their disk cache limits and evicted idle connections to reach the third target. Each configuration ran once. [SPDK AIO process samples](samples/metaserver/cebef77-physical-memory-aio.csv)

```sh
python3 tests/benchmarks/metaserver_node_postgres.py --build build --output ms-memory.csv \
  --workload mixed --clients 16 --blobs 128 --stripe-kib 512 --rpc-workers 32 \
  --ms-pool-size 8 --disk-delay-us 20000 --memory-limit-mib 2048 --rounds 3
python3 tests/benchmarks/metaserver_seal_aio.py --build build --data-dir "$TMPDIR" \
  --output ms-aio-64 --scenario outage --memory-limit-mib 64
```

<a id="photon-physical-scheduler"></a>

## Photon scheduling for physical maintenance

Measured on 2026-12-01 against the native worker at `e17d683` and the Photon worker at `94fe8e9`. One MS and one RS used real loopback RPC and PostgreSQL 15.19 on tmpfs with 32 MiB shared buffers, a 128 MiB WAL target and synchronous commits. The Clang 16/libc++ Release build ran on a Linux VM with 32 logical CPUs. Eight simulated nodes advertised 128 disks. The CS adapter returned identity-checked receipts immediately or waited 20 ms per physical packet. Each trial verified every durable slot in the catalog.

Each 4 GiB EC_UAW 4+2 Blob used 512 KiB stripes and sixteen Groups of eight 64 MiB physical units, including the two redo units. The driver used 16 clients, 32 foreground RPC workers and eight foreground PG connections. Unpaced trials completed 384 Blobs and 49,152 Seals. Paced trials completed 512 Blobs and 65,536 Seals. Results are medians of three independent trials per configuration with run order rotated. Each configuration used a fresh database. The native baseline used the same benchmark delay injection and concurrency measurement. A filesystem inventory ran during part of the unpaced comparison. Bulk deletion began after all measurements finished.

| CS reply and foreground workload | Physical execution | Durable Seals/s | Foreground Blobs/s | Close p99 (ms) | MS cores | PG cores | Drain CPU (ms/1,000 Seals) |
|---|---|---:|---:|---:|---:|---:|---:|
| Immediate, unpaced | 16 native threads | 3,517 | 60.4 | 957.3 | 1.05 | 3.12 | 31.1 |
| Immediate, unpaced | Photon, depth 16 | 3,719 | 60.6 | 755.2 | 1.13 | 3.28 | 23.1 |
| Immediate, unpaced | Photon, depth 128 | 4,333 | 60.0 | 978.5 | 1.29 | 3.71 | 21.0 |
| 20 ms per packet, unpaced | 16 native threads | 1,387 | 61.7 | 915.1 | 0.44 | 1.38 | 66.9 |
| 20 ms per packet, unpaced | Photon, depth 16 | 1,358 | 61.5 | 862.0 | 0.43 | 1.34 | 53.7 |
| 20 ms per packet, unpaced | Photon, depth 128 | 4,021 | 58.4 | 885.9 | 1.19 | 3.53 | 21.1 |
| Immediate, 40 Blobs/s | 16 native threads | 5,023 | 40.0 | 15.2 | 0.31 | 0.97 | 29.2 |
| Immediate, 40 Blobs/s | Photon, depth 128 | 5,091 | 40.0 | 16.6 | 0.27 | 0.88 | 22.0 |

Each in-flight slot admits one packet, which can carry up to 32 Seal decisions for one disk. The delayed adapter observed 128 packets waiting at once at depth 128. At the same depth of 16, moving the waiting calls to Photon changed drain CPU by -19.8% under 20 ms replies. Increasing Photon depth to 128 completed 2.90 times as many Seals/s as the native baseline in this workload. Drain CPU divides the MS CPU time after the last foreground reply by the outstanding Seal count at that boundary. Whole-run MS cores exclude the load-driver threads and include foreground service work. PostgreSQL CPU is sampled separately. The paced runs had little work left at that boundary, so use the whole-run CPU comparison for sizing.

At 40 offered Blobs/s, moving from 16 native lanes to the default Photon depth changed MS CPU by -13.0%. Median Close p99 moved from 15.2 to 16.6 ms. A separate depth-128 experiment capped each receipt transaction at 128 tickets. It used 512 report calls versus 303 and produced a Close p99 of 18.5 ms. The implementation retains the existing 256-ticket transaction ceiling. Under an unpaced burst with immediate receipts, average MS CPU rose from 1.05 to 1.29 cores as throughput rose. With 20 ms replies, foreground lifecycle throughput moved from 61.7 to 58.4 Blobs/s. The in-flight limit bounds background RPC admission. Foreground and background still share the host and the PostgreSQL instance.

A separate fixture with four real SPDK AIO ChunkServer processes, RS, MS and PostgreSQL exercised physical recovery. For a 4 KiB, three-replica Blob the probe published the Group with Sync, paused one CS before Close and held it across a physical attempt timeout. Both healthy slots became durable in 68 ms. The paused slot became durable 28 ms after its CS resumed and SDK PRead verified all 4,096 bytes. Those timings describe one recovery run. [Per-trial measurements](samples/metaserver/94fe8e9-photon-physical.csv) · [Disk outage fixture](../../tests/benchmarks/metaserver_seal_aio.py)

Reproduce the default slow-CS configuration with the node benchmark below. Set the delay to zero for immediate receipts. Use `--blobs 512 --arrival-blobs-per-second 40` for the paced measurement. `--physical-max-inflight 16` measures the same scheduler at the old admission depth.

```sh
python3 tests/benchmarks/metaserver_node_postgres.py --build build --output ms-photon.csv \
  --workload mixed --clients 16 --blobs 384 --stripe-kib 512 --rpc-workers 32 \
  --ms-pool-size 8 --physical-max-inflight 128 --disk-delay-us 20000 --rounds 3
```

<a id="background-claim-capacity"></a>

## Bounded physical claims and foreground isolation

Measured on 2026-12-01 on a 32-vCPU Linux VM with Clang 16 and libc++ Release builds. Each timing run started a fresh PostgreSQL 15.19 primary on tmpfs with 32 MiB shared buffers, a 128 MiB WAL target, fsync, synchronous commit and full-page writes. A real MS listener and RS served 128 registered targets. The disk adapter returned valid physical Seal proofs immediately. Ordinary INFO logs remained enabled. Each trial published 384 four-GiB logical Blobs in the EC_UAW 4+2 layout with 512 KiB stripes, 64 MiB units, 6,144 Groups and 49,152 disk decisions. The harness verified published mappings, local UIDs, every durable proof and an empty Ready index. [Benchmark](../../tests/benchmarks/metaserver_node_bench.cc) · [Runner](../../tests/benchmarks/metaserver_node_postgres.py)

The same benchmark instrumentation was compiled against both code revisions. A candidate/baseline, baseline/candidate, candidate/baseline sequence used 16 concurrent callers, 32 foreground RPC workers, eight foreground SQL connections and 16 disk lanes. CPU figures cover the timed lifecycle and drain. MS CPU subtracts the loopback load threads and the sampling thread from process CPU. It includes the disk stub running on MS lanes. PostgreSQL CPU sums the private postmaster and its backends. One core means one CPU-second per elapsed second. Control-plane rates describe logical metadata publication and physical-ticket confirmation. Disk data throughput requires real CS I/O.

| Median of three unpaced trials | Main at `56289ef` | Candidate at `77f9687` |
|---|---:|---:|
| Completed foreground Blob lifecycles/s | 63.75 | 62.20 |
| Close RPC P99 | 766 ms | 759 ms |
| Physical Seal confirmations/s, including drain | 1,697 | 3,561 |
| Accumulated claim time | 22.35 s | 2.58 s |
| Accumulated receipt-recording time | 5.19 s | 4.64 s |
| Pending tickets at last foreground response | 42,512 | 48,576 |
| Time to drain remaining tickets | 22.17 s | 7.26 s |
| Oldest sampled due ticket during drain | 22.36 s | 7.59 s |

Physical completion improved by 2.10×, while median foreground throughput fell by 2.4%. The foreground ranges were 58.73–64.28 and 55.76–63.73 Blobs/s. Close P99 ranged from 762 to 858 ms on main and from 691 to 925 ms on the candidate. The finite workload and these overlapping ranges limit conclusions about tail latency. The candidate intentionally transfers work to the drain when the foreground pool is full. Median receipt-handler calls fell from 473 to 391 while claim calls rose from 199 to 216. Stage counters include idle claim attempts sampled through final verification. The stage durations are accumulated time per run. In an earlier paired screen, `b80e6c7` allowed a full 256-ticket claim during pressure. Physical completion reached 3,849/s, with 3.6% lower foreground throughput and 4.6% higher median Close P99 than its paired baseline. The final policy caps those bursts at two tickets per free lane. [Scheduler](../../src/metaserver/background/physical_worker.cc) · [Per-trial samples](samples/metaserver/77f9687-background-claims.csv)

### Matched foreground arrival rate

A separate baseline/candidate, candidate/baseline, baseline/candidate sequence offered 40 Blob lifecycles/s, with the same 16 callers and eight foreground PG connections. Each 4 GiB Blob generates 128 physical confirmations, giving a demand of 5,120/s while writers are active. Lifecycle latency starts at the scheduled arrival and includes time waiting for a client. The per-RPC Close timer starts when that client issues Close. Use `--arrival-blobs-per-second 40` to repeat this experiment. [Paced driver](../../tests/benchmarks/metaserver_node_bench.cc) · [Per-trial samples](samples/metaserver/77f9687-background-claims.csv)

| Median of three trials at 40 Blobs/s | Main at `56289ef` | Candidate at `77f9687` |
|---|---:|---:|
| Applied foreground Blobs/s | 40.02 | 40.02 |
| Foreground lifecycle P99 | 41.13 ms | 30.45 ms |
| Close RPC P50 / P99 | 9.71 / 21.04 ms | 9.90 / 15.27 ms |
| Confirmed physical Seals/s, including drain | 1,965 | 5,096 |
| Pending at last foreground response | 28,696 | 593 |
| Remaining drain time | 15.38 s | 0.049 s |

The observed Close P99 ranges were 18.94–33.33 ms and 14.72–39.38 ms respectively. Both versions met the offered foreground rate and the candidate kept up with nearly all the physical work over the 9.6-second foreground interval. Shared CPU and PostgreSQL resources still allow individual trials to vary.

### CPU and concurrency

| Concurrent callers / RPC workers / foreground PG connections | PG buffers / maximum WAL | Trials | Foreground Blobs/s | Physical confirmations/s | MS cores during foreground | MS cores during drain | PG cores across both phases |
|---|---|---:|---:|---:|---:|---:|---:|
| 16 / 32 / 8 | 32 / 128 MiB | 3 | 62.20 | 3,561 | 2.23 | 0.20 | 3.00 |
| 48 / 64 / 16 | 32 / 128 MiB | 3 | 52.71 | 3,252 | 7.25 | 0.19 | 4.34 |
| 48 / 64 / 16 | 256 / 2,048 MiB | 3 | 54.98 | 3,285 | 6.61 | 0.19 | 4.46 |
| 96 / 64 / 16 | 32 / 128 MiB | 1 | 80.90 | 4,144 | 7.04 | 0.21 | 3.83 |
| 128 / 128 / 32 | 32 / 128 MiB | 2 | 60.17 | 3,503 | 15.02 | 0.21 | 5.03 |

Increasing caller, RPC and PG connection concurrency raised foreground MS CPU to 15.02 of 32 cores at 128 callers. Close P99 reached 3.17 s in that configuration. Even with immediate disk acknowledgements, the drain spent about 0.2 MS cores. One coordinator waits for each SQL claim and receipt transaction on one physical connection. More disk lanes cannot overlap those waits. Increasing both PG buffers and the WAL target at 48 callers changed median physical throughput by 1.0%. PostgreSQL also had spare aggregate CPU. These results establish a single-worker bottleneck and leave the primary's ultimate throughput open. The 96-caller peak was a single trial. As an engineering target, 64 full four-GiB Blobs/s generate 8,192 Seal confirmations/s at this geometry. The 16-caller candidate reached 43.5% of that confirmation rate. [Worker](../../src/metaserver/background/physical_worker.cc) · [Connection ownership](../../src/metaserver/sql/store.cc) · [Per-trial samples](samples/metaserver/77f9687-background-claims.csv)

Cold connection establishment exposed a separate limit at 128 callers, 128 RPC workers and 64 foreground SQL connections. With default libpq settings, the baseline trial and both candidate attempts returned RPC errors before completing verification. A candidate also logged a PostgreSQL connection timeout. In a separate loopback control with `PGGSSENCMODE=disable` and the same password-authenticated fixture, one run of each version completed. The candidate reached 38.58 foreground Blobs/s, 2,591 confirmations/s, 12.29 foreground MS cores and a 5.12 s Close P99. Main reached 30.93 Blobs/s, 853 confirmations/s, 13.77 foreground MS cores and a 6.60 s Close P99. These single runs cannot separate connection negotiation costs from scheduling and queuing. Failed attempts are identified in the sample file and excluded from throughput calculations.

To reproduce an unpaced candidate trial, select a build containing the benchmark and make PostgreSQL server binaries available to the test fixture.

```sh
KYTE_TEST_PG_DATA_ROOT=/dev/shm python3 tests/benchmarks/metaserver_node_postgres.py \
  --build "$BUILD_DIR" --output "$OUTPUT_CSV" --workload mixed --blobs 384 --clients 16 \
  --physical-workers 16 --rpc-workers 32 --ms-pool-size 8 --rounds 3
```

### PostgreSQL statement and plan evidence

Two diagnostic runs traced individual SQL commands in a smaller 64-Blob workload with eight writers. Counts include `BEGIN` and `COMMIT` and exclude connection return. The command trace used the first optimization commit, `b80e6c7`. The final commit changed the maximum claim size under pressure and retained the SQL statements. Healthy receipt transactions include the Ready delete and the Group and ticket updates. The claim still commits before any CS call, and publication still checks current authority.

| Diagnostic | Main at `56289ef` | Candidate at `b80e6c7` |
|---|---:|---:|
| SQL commands per successful nonempty claim | 11 in 32 claims | 9 in 33 claims |
| SQL commands per healthy receipt transaction | 10 in 70 transactions | 8 in 58 transactions |
| Ready scans exceeding 10 ms in a separate 192-Blob EXPLAIN run | 84 | 0 |

All 84 slow baseline plans selected a bitmap heap scan and sorted before applying `LIMIT`. One returned 256 tickets after sorting 13,568 rows. A separate 64-Blob candidate run captured every Ready scan. All 38 used an index scan and the median full-page SQL execution took 0.257 ms. These traces include PostgreSQL instrumentation overhead and are separate from the paired throughput trials. The preference for ordered index access is local to physical claim and receipt transactions. [PostgreSQL transaction setup](../../src/metaserver/sql/store.cc) · [Claim traversal](../../src/metaserver/background/work_claim.cc)

<a id="range-worker-capacity"></a>

## Foreground publication and physical work under load

On 2026-12-01, `679dbc6` ran three times with one real RS, one MS and PostgreSQL 15.19 on tmpfs.
WAL, fsync, full-page writes and synchronous commit were enabled. The Release build used Clang 16 and libc++.
Each fresh catalog placed 384 four-GiB Blobs over 128 simulated disks on eight nodes, with 16 concurrent writers,
32 MS RPC workers, eight SQL connections and 16 physical workers. Each 4+2 EC_UAW Blob used sixteen 256 MiB
Groups, each with eight 64 MiB units including redo. The benchmark supplied acknowledged progress and an immediate
response from the disk adapter. Every run checked the published EOF, writer release, all 49,152 durable Seal
confirmations and an empty physical work queue.

| Measure | Median of three runs | Observed range |
|---|---:|---:|
| Foreground Blob lifecycles per second | 61.55 | 57.42–63.00 |
| Foreground Close RPC P99 | 820 ms | 754–893 ms |
| Physical Seals confirmed per second, including final drain | 1,805 | 1,795–1,870 |
| Pending physical slots at last foreground response | 41,995 | 41,989–42,248 |
| Time to drain remaining work | 20.46 s | 19.96–20.75 s |
| Oldest sampled due ticket during drain | 20.64 s | 20.13–20.93 s |
| Accumulated claim / disk adapter / result recording time | 21.76 / 0.049 / 3.92 s | Three independently sampled stage counters |

At 256 GiB/s of logical full-stripe writes, 4 GiB Blobs require 64 closes and 8,192 physical confirmations
per second. The measured foreground covered 96.2% of that lifecycle rate. Physical completion covered 22.0%,
a 4.54-fold throughput gap. The lower aggregate target of 3 GiB/s needs 96 confirmations/s under the same geometry.
These are conversions for a finite control-plane workload. They exclude payload transmission and hardware latency.

Ready-to-lease transitions already share an indexed scan. They still load the current tasks and Groups, validate
the exact decisions, move ready keys to lease expiry and persist claim generations. Each completion validates the
original claim again before it updates the Group and removes that ready key. Claiming consumed the most measured
coordinator time. This includes SQL, locking, encoding and process logging. The measured stages do not isolate
PostgreSQL media latency. Evaluate grouped claim and result updates with a sustained arrival rate, oldest-ready age
and foreground Close P95/P99. A large tail cut also detaches each removed mapping in its foreground transaction.

[Raw MS samples](samples/metaserver/679dbc6-worker-capacity.csv) · [Range latency samples](blob-sync.md#range-publication) · [Reproduction command](#worker-owned-seals)

<a id="worker-owned-seals"></a>

## MS-owned physical Seal after Close

On 2026-11-30 (UTC+8), we compared writer delivery and CS push confirmations at `97258ad` with the MS worker at `ad8343e`. Both Release builds used Clang 16, libc++, PostgreSQL 15.19 on tmpfs, committed WAL, 32 MiB shared buffers and a 128 MiB WAL target. The host exposed 32 CPUs. Each condition ran three times on fresh databases. Tables give the median of the per-run statistics. P99 is per RPC type within a run.

### Catalog and worker under load

One RS, one MS, 32 foreground RPC workers, 16 physical workers and eight MS pool connections served 16 concurrent writers. Placement covered 128 disks across eight nodes. Each 4 GiB EC_UAW 4+2 Blob used a 512 KiB stripe and 16 Groups, each with four 64 MiB data Chunks, two parity Chunks and two redo Chunks. The driver supplied acknowledged write progress. The baseline simulated an immediate disk Seal and reported it over loopback. The worker arm called a mock disk adapter with immediate responses. Both exercised the actual Close RPC, MS transactions and PostgreSQL. The driver verified every EOF, all eight durable slots per Group, writer release and an empty ready index. [Control samples](samples/metaserver/ad8343e-worker-seal-control.csv)

| Blobs per run | Delivery | Foreground lifecycles/s | Close RPC P99 | Confirmed slots/s, including drain | Pending at foreground completion | Time to drain the remainder |
|---:|---|---:|---:|---:|---:|---:|
| 48 | Disk push | 45.54 | 477 ms | 5,428 | 608 | 0.062 s |
| 48 | MS worker | 54.83 | 484 ms | 1,551 | 6,144 | 3.215 s |
| 384 | Disk push | 49.81 | 634 ms | 6,203 | 312 | 0.091 s |
| 384 | MS worker | 62.78 | 804 ms | 1,783 | 42,243 | 21.210 s |

The longer run generated 49,152 physical decisions. The worker spent a median 21.23 s in claims, 4.71 s recording results and 0.052 s in the mock execution stage. A claim moves a ready key to the lease expiry and updates the ticket generation. Completion updates each affected Group, completes the tickets and removes their leased ready keys. The previous delivery path could accept healthy confirmations under the claim written by Close. The new worker sent a median of 42,475 slots in 14,823 multi-item calls. Other slots took individual calls. The maximum observed age of the first overdue ready key during drain was a median of 21.39 s. Sampling starts at foreground completion and excludes future-due leases.

An aggregate logical rate of 3 GiB/s at this geometry needs 96 confirmations/s. The reference target of 128 SSDs delivering 3 GiB/s of physical writes each corresponds to 256 GiB/s of logical writes and 8,192 confirmations/s for full stripes. The worker sustained 21.8% of the latter target in this single-MS catalog test. Evidence of sustained confirmation throughput and a bounded queue age under representative foreground load is the acceptance criterion for that deployment. Multi-host storage, network latency and multiple concurrent MS coordinators require separate measurement.

### Public SDK with explicit Sync

Eight concurrent SDK writers each completed four 32 MiB Blobs in waves. Each Blob received 512 KiB Appends, an explicit Sync with verified EOF and a Close. This fixture used the public SDK, real loopback MS and CS RPCs, and eight RAM-backed CS processes. The same public-ABI probe ran with each revision's SDK library and services. Each trial checked the first and last 4 KiB from a new handle, 256 physical confirmations and an empty ready index after the SDK process exited. These measurements cover a single private Group per Blob. [SDK samples](samples/metaserver/ad8343e-worker-seal-sdk.csv)

| Delivery | Sync P99 | Close after Sync P99 | Acknowledged Append window | Complete Blob workload |
|---|---:|---:|---:|---:|
| Disk push | 60.94 ms | 24.58 ms | 1,877 MiB/s | 1,149 MiB/s |
| MS worker | 59.22 ms | 14.79 ms | 1,536 MiB/s | 1,042 MiB/s |

The shorter Sync P99 moved by 1.72 ms. Three local samples do not establish a Sync speedup. The SDK test includes data transfer, EC encoding and scheduling. Its throughput cannot isolate the cost of Seal. Cross-Group barriers waiting on an offline predecessor have a separate fault test. [Sync contract](../publish/sdk.md)

Run the control driver with `--workload writer-seals` at the baseline revision and `--workload mixed` at the candidate. Keep the other arguments identical. Run the SDK probe with the benchmark targets built in Release mode.

```bash
python3 tests/benchmarks/metaserver_node_postgres.py --build "$BUILD_DIR" --workload mixed \
  --clients 16 --blobs 384 --stripe-kib 512 --physical-workers 16 --rpc-workers 32 \
  --ms-pool-size 8 --rounds 3 --output worker-control.csv
python3 tests/benchmarks/sdk_writers_postgres.py --build "$BUILD_DIR" --writers 8 --waves 4 \
  --total-mib 1024 --append-kib 512 --sync-before-close --rounds 3 --output worker-sdk.csv
```

<a id="seal-process-log"></a>

## Seal receipt commands with process-only deletion logging

On 2026-11-30 (UTC+8), the schema-19 working tree based on `d00c2f9` repeated the command trace on the same 32-vCPU VM. The Release Clang 16/libc++ benchmark used a real MS listener, RS and PostgreSQL 15.19 with data and WAL on tmpfs. Ordinary INFO logs went to a local file through stderr. Each of three fresh databases served 16 concurrent writers, 48 four-GiB Blobs and 128 simulated healthy disks. Geometry was EC_UAW 4+2 with 512 KiB stripes and 64 MiB physical Chunks. The MS used 32 RPC workers, eight foreground SQL connections and 16 physical workers. PostgreSQL used 32 MiB shared buffers, a 128 MiB WAL target and synchronous commit. Each run included the full receipt drain. Benchmark executable SHA-256 was `6b383b7b68b0dfd1790feec53a865f2d20fe8defcae74fac1dd3348b998a0335`.

| Trial | Disk reports | One-slot reports | Confirmed slots | Receipt SQL commands including pool reset | Group locking read share of PG Execute time |
|---|---:|---:|---:|---:|---:|
| 1 | 2,341 | 846 | 6,144 | 33,357 | 51.22% |
| 2 | 2,379 | 809 | 6,144 | 33,699 | 50.29% |
| 3 | 2,279 | 849 | 6,144 | 32,799 | 57.25% |

All 18,432 slots were confirmed by their writer-assisted path. Each of the 2,504 one-slot reports issued 11 commands, down from 13 in schema 18. Across all batches the observed shape was `9 + 2 × distinct Groups`. Receipt transactions no longer sampled the database clock for logging or inserted a deletion manifest. The measurements count commands and time inside PostgreSQL Execute. Application throughput under a slow stderr collector was outside this experiment. [Stage totals per trial](samples/metaserver/d00c2f9-pg19-seal-log-only.csv) · [Schema-18 baseline](#disk-seal-sql) · [Benchmark runner](../../tests/benchmarks/metaserver_node_postgres.py)

A separate sink-failure check ran eight writers and 16 Blobs with stderr redirected to Linux `/dev/full`, which rejects writes with `ENOSPC`. All 256 Groups and 2,048 physical Seal receipts completed, with zero failed disk-report frames and zero fallback Seals. A standalone MS with a disconnected stderr pipe also served four Create, Lookup and Delete cycles against a real RS and PostgreSQL. The name disappeared after each deletion and every recreation received a fresh ID.

<a id="ms-postgres-capacity"></a>

## MetaServer capacity with PostgreSQL on disk and tmpfs

On 2026-11-30 (UTC+8), the writer-assisted control benchmark at production revision `d00c2f9` compared three storage configurations on the same 32-vCPU Xeon Platinum 8582C Linux VM using Clang 16 and libc++ in Release mode. One RS, one MS and 128 simulated disks on eight logical nodes used loopback TCP. Every independent writer created, opened and closed a 4 GiB EC_UAW 4+2 Blob, obtained one 16-Group grant and supplied full-stripe evidence for 64 MiB physical Chunks. Each successful trial checked every published EOF, all eight durable slot flags per Group and an empty Ready index. The rate includes the time to finish the last physical confirmation. This workload measures control operations with immediate simulated disk I/O. [Control benchmark](../../tests/benchmarks/metaserver_node_bench.cc) · [SDK payload scaling](blob-foreground.md#shared-cluster-writers)

* **Disk PG** ran PostgreSQL 15.19 with data and WAL on an ext4 virtual disk.
* **Tmpfs PG** ran the same server on tmpfs. Both PostgreSQL configurations used fsync, synchronous commit and full-page writes, with 32 MiB shared buffers and a 128 MiB WAL target unless specified. Tmpfs removes persistent storage latency and loses contents on host power loss.
* **Volatile MS catalog** injected the unit-test transactional memory store at the MS storage boundary and advanced its transaction clock with wall time. All clients, wire calls, disk-session validation at RS, Seal scheduling and final catalog checks still ran. RS continued to use PostgreSQL on tmpfs. This diagnostic removes MS SQL round trips, database concurrency control and persistent writes together. [Memory store](../../tests/ut/metaserver_fixture.cc)

The instrumented runs sampled PostgreSQL activity, backend CPU, WAL timing and `pg_stat_statements` at roughly 220 ms intervals. Samples nearest the common start and fully drained end supply counter differences. SQL execution and WAL sync times can overlap across database workers. The RPC worker and SQL pool settings below apply to MS. RS kept its normal settings. Each run used a fresh namespace and the same 16 MS physical workers. Across 68 instrumented trials, 67 validated all 7,913,472 expected Seal slots. One Close failed in a concurrency sweep. Its error is retained in the per-trial CSV and its throughput is left blank.

Each 4 GiB Blob fills 16 Groups. Every Group has four data, two parity and two redo Chunks. Both empty redo Chunks need a Seal confirmation. This costs 32 confirmations per logical GiB. At 3 GiB/s of physical bandwidth per SSD, full-stripe 4+2 writes deliver at most 2 GiB/s of logical data per SSD. The 128-disk target therefore needs **64 Blobs, 1,024 Groups and 8,192 confirmations per second**. For a measured run, divide the lower of foreground Blobs/s × 4 and completed confirmations/s ÷ 32 by two to estimate full-speed SSD equivalents. This conversion assumes balanced I/O, full Blobs and one publication at Close. A capacity limit on the number of idle disks or stored Blobs requires a separate catalog-size test.

Each row is the median of three independent trials. Volatile-catalog rates describe the control path with transaction state in memory. The last two columns are throughput equivalents calculated from the simulated workload.

| MS catalog | RPC workers / PG connections | Writers | Blobs per trial | Foreground Blobs/s | Close P99 ms | Fully confirmed Seals/s | Logical GiB/s equivalent | Full-speed SSD equivalents |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Disk PG | 4 / 8 | 16 | 384 | 30.94 | 653 | 3,111 | 97.2 | 48.6 |
| Tmpfs PG | 4 / 8 | 16 | 384 | 37.65 | 589 | 3,783 | 118.2 | 59.1 |
| Disk PG | 32 / 8 | 16 | 1,536 | 46.64 | 663 | 5,953 | 186.0 | 93.0 |
| Tmpfs PG | 32 / 8 | 16 | 1,536 | 51.04 | 746 | 6,508 | 203.4 | 101.7 |
| Volatile MS catalog | 32 / — | 16 | 1,536 | 259.59 | 30 | 33,059 | 1,033.1 | 516.5 |
| Tmpfs PG | 32 / 8 | 24 | 1,536 | 54.63 | 1,039 | 6,951 | 217.2 | 108.6 |
| Disk PG | 64 / 8 | 48 | 1,536 | 57.14 | 1,114 | 7,264 | 227.0 | 113.5 |
| Tmpfs PG | 64 / 8 | 48 | 1,536 | 63.55 | 1,180 | 8,068 | 252.1 | 126.1 |
| Disk PG, 256 MiB buffers and 2 GiB WAL target | 64 / 8 | 48 | 1,536 | 57.24 | 985 | 7,265 | 227.0 | 113.5 |
| Tmpfs PG, 256 MiB buffers and 2 GiB WAL target | 64 / 8 | 48 | 1,536 | 65.35 | 981 | 8,324 | 260.1 | 130.1 |
| Volatile MS catalog | 64 / — | 48 | 1,536 | 282.84 | 74 | 36,055 | 1,126.7 | 563.4 |

With 64 RPC workers, eight SQL connections and 48 writers on tmpfs, the three 1,536-Blob runs processed 7,699, 8,068 and 8,465 confirmations/s. One run crossed 8,192/s. The median Close P99 was 1.18 s, and every slot was confirmed by its disk without a fallback worker. With 256 MiB shared buffers and a 2 GiB WAL target, tmpfs produced 7,623, 8,324 and 8,780/s. Two trials crossed the target. The median foreground rate was 65.35 Blobs/s with a 981 ms Close P99. Single-setting trials measured 8,166/s with the larger buffers only and 8,342/s with the larger WAL target only. Their results overlap the baseline three-run range. On ext4, the larger profile completed 7,093 to 7,519 confirmations/s with a median of 7,265/s, effectively matching the 7,264/s median of the smaller profile. Validate service latency objectives, sustained arrivals, a persistent primary, failover and a populated catalog before using the peak for deployment sizing.

Holding 32 MS RPC workers, eight MS connections and 16 callers constant, each run closed 1,536 Blobs and confirmed 196,608 slots. Moving PostgreSQL from ext4 to tmpfs raised median completions from 5,953 to 6,508/s. Cumulative WAL sync time across database backends fell from 20,950 ms to 1.1 ms per run. Replacing the MS SQL store with the volatile catalog at the same concurrency raised completions to 33,059/s and reduced median per-run Close P99 from 746 to 30 ms. RS still validated the same disk sessions against PostgreSQL. The difference includes SQL generation, protocol round trips, database execution, concurrency control and persistence.

Two interventions exposed the effect of SQL concurrency.

* On tmpfs, limiting only the PostgreSQL server and its children to four and then eight vCPUs raised median throughput from 3,349 to 5,248 confirmations/s over two 768-Blob runs per setting. The MS, RS and senders retained the same CPU affinity, with 32 MS RPC workers, eight SQL connections and 16 callers throughout. The PG CPU limit applies to both RS and MS queries on the shared server.
* With 16 MS RPC workers and 16 callers, increasing MS connections from eight to 16 reduced throughput from 6,352 to 4,971/s in paired 384-Blob trials. Database rollbacks rose from 1,118 to 3,788 and sampled active sessions waiting on transaction IDs increased from 0.86 to 1.27. The logs also contained SQLSTATE `40001`. The rollback counter includes all rollbacks in the measured database. With the same 16-worker, 16-connection setup, one 32-caller trial failed to receive a Close response.

The longer 32-worker tmpfs trials executed a median 321,823 catalog SELECTs, 403,357 INSERT or UPSERT calls and 92,899 DELETEs against `ms_records` for 196,608 completed slots. At 64 workers and 48 writers on tmpfs, natural batching increased the median confirmations per disk report from 2.33 to 6.49. The same 196,608 confirmations took a median 266,837 SELECTs, 298,514 INSERT or UPSERT calls and 40,375 DELETEs. A disk currently confirms a batch in one transaction. Reports arriving from different disks can re-read and update the same Group. Measure bounded batches of already queued reports from multiple disks. Verify each session and ticket, update each Group once and acknowledge the disks only after commit. Send a lone report immediately. Use a persistent primary to test latency, retries, oldest Ready age and failover under mixed foreground load. [Receipt implementation](../../src/metaserver/unit_receipts.cc) · [Per-trial rates, waits and WAL counters](samples/metaserver/d00c2f9-pg-media-capacity.csv)

To reproduce the 32-worker storage comparison, set `BUILD_DIR` to the directory containing the benchmark and RS binaries, and `PG_DISK_DIR` to a private writable directory on the target disk. Both filesystems need space for the catalog and WAL. Use fresh output filenames for each campaign.

```sh
for medium in disk tmpfs; do
  pg_root="$PG_DISK_DIR"
  if [ "$medium" = tmpfs ]; then pg_root=/dev/shm; fi
  KYTE_TEST_PG_DATA_ROOT="$pg_root" python3 tests/benchmarks/metaserver_node_postgres.py \
    --build "$BUILD_DIR" --output "ms-writer-capacity-$medium.csv" --workload writer-seals \
    --clients 16 --blobs 1536 --rpc-workers 32 --ms-pool-size 8 --physical-workers 16 \
    --group-window 64 --expected-mib 0 --stripe-kib 512 --rounds 3
done
```

For the 48-writer comparison, set `--clients 48 --rpc-workers 64`. Supply `--pg-shared-buffers-mib 256 --pg-max-wal-mib 2048` for the larger PostgreSQL profile. The runner records its settings and each phase in the output CSV. Enable `pg_stat_statements`, `track_io_timing` and `track_wal_io_timing` separately when collecting database counters.

<a id="disk-seal-sql"></a>

## SQL commands and row waits in a disk Seal report

On 2026-11-30, the writer-assisted benchmark at `d00c2f9` ran three trials each on tmpfs and ext4 PostgreSQL 15.19. Each trial used 48 four-GiB EC_UAW 4+2 Blobs, 16 writers, 32 MS RPC workers, eight MS database connections and the same 128 simulated disk senders. PostgreSQL logged every statement's Execute duration and lock waits crossing 2 ms. Its diagnostic log was on tmpfs for both media. Each trial verified 768 Groups, all 6,144 Seal slots and an empty Ready index, with zero worker fallback. [Host and storage configuration](#ms-postgres-capacity) · [Per-stage samples](samples/metaserver/d00c2f9-seal-receipt-statements.csv)

| Receipt SQL metric, median of three trials | Disk PG | Tmpfs PG |
|---|---:|---:|
| Read and lock the Group row | 51.8% | 55.2% |
| Write the updated Group row | 13.7% | 23.0% |
| Commit | 24.8% | 3.4% |
| Group locking read P50 / P99 | 0.017 / 5.407 ms | 0.018 / 3.117 ms |

Every logged lock acquisition crossing the threshold within these receipt commands occurred during the Group locking read. Percentages divide each stage’s cumulative Execute time by the total for accepted receipt commands in the same trial. Group read timings include lookup, row fetch and any lock wait. Execute times can overlap across connections and exclude client transport, database connection acquisition, RS resolution, and PostgreSQL Parse and Bind time. Detailed logging was enabled for attribution. Use the separate capacity measurements for sizing.

The six trials contained 12,204 accepted report transactions. Each began at `READ COMMITTED`, checked primary and schema, locked the requested Work tickets in one query, then read and rewrote each touched Group. The first write created a savepoint. The transaction deleted the Ready index entries, saved the completed Work tickets, sampled the database clock, inserted the deletion audit manifest, checked primary and schema again and committed. The pooled connection then issued `DISCARD ALL`. For a batch of `N` valid new receipts touching `G` distinct Groups, all transactions matched `10 + 2 × G + ceil(N / 32)` sequential SQL commands including connection reset. A single receipt took 13 commands. Each Group occupied eight distinct disks and underwent eight Group row updates across independent disk reports. [Receipt application](../../src/metaserver/unit_receipts.cc) · [SQL transaction](../../src/metaserver/sql/store.cc) · [Audit manifest](../../src/metaserver/metadata_audit.cc)

<a id="writer-seal-capacity"></a>

## Writer Seal receipts at the 128-disk target

On 2026-11-30 (UTC+8), production revision `5f54c94` ran on a 32-vCPU Xeon Platinum 8582C Linux VM, built with Clang 16 and libc++ in Release mode. A real RS, one MS with four foreground RPC workers and 16 physical workers, and PostgreSQL 15.19 shared the host. PostgreSQL used an ext4 virtual disk, eight MS connections, 32 MiB shared buffers, fsync, full-page writes and synchronous commit. Each trial started with an empty namespace and 128 registered disk sessions across eight nodes. The three short worker-first trials preceded the three short writer-assisted trials. All performance trials ran sequentially.

Each writer created and closed a 4 GiB EC_UAW 4+2 Blob with a default private grant of 16 Groups, a 512 KiB stripe and 64 MiB physical Chunks. The control driver supplied full-stripe write evidence and modeled zero CS storage time. The worker arm used the worker-first Close and separate session retirement. The writer arm called the production `CloseHandle` RPC. Each simulated disk sent its returned Seal decisions to the real MS over loopback, with one sender and at most 128 pending receipts per disk. A failed report left tickets for the ordinary five-second MS fallback. The simulated disks used native socket clients and a cold SDK endpoint cache on the first report. The fixture exercised RS lookup, MS validation and PostgreSQL commits. Device I/O, SDK-to-CS transfer and inter-host bandwidth require separate tests. The historical sender is available with `git show d00c2f9:tests/benchmarks/metaserver_disk_reports.h`. [Driver](../../tests/benchmarks/metaserver_node_bench.cc)

| First Seal delivery | Concurrent writers | Blobs per trial | Foreground Blobs/s | Close P99 (ms) | Committed Seals/s including drain | Tickets pending at last foreground completion | Worker receipts across three trials |
|---|---:|---:|---:|---:|---:|---:|---:|
| MS worker | 32 | 96 | 68.20 | 721 | 438 | 12,175 | 36,864 / 36,864 |
| Writer-assisted | 32 | 96 | 26.65 | 3,381 | 2,286 | 433 | 86 / 36,864 |
| Writer-assisted | 8 | 384 | 22.46 | 469 | 2,853 | 402 | 0 / 147,456 |
| Writer-assisted | 16 | 384 | 31.61 | 596 | 3,158 | 1,506 | 708 / 147,456 |
| Writer-assisted | 32 | 384 | — | — | — | — | Both extended attempts exceeded a foreground control deadline |

Rates, P99 and pending counts are medians of three completed trials. The Seal clock starts at the first foreground call and ends after disk senders finish and the durable Ready index is empty. Every completed trial also checked final Blob EOF, cleared reservations and all eight durable slots in every Group. Neither aborted trial contributes a throughput sample. One identified Create as the call that exceeded its deadline. At equal short-burst load, writer-first delivery improved fully drained throughput by 5.22× while foreground Close P99 rose from 0.72 to 3.38 seconds. At 16 writers in the extended run, the median trial sent 49,152 confirmations in 12,325 disk reports (3.99 per report), and PostgreSQL reported serialization conflicts. If that batch occupancy carries over, 8,192 confirmations/s would need about 2,050 disk reports/s. Each production report discovers MS through RS and MS checks the disk session against RS. Each Group places its eight slots on distinct disks. A report from one disk can therefore confirm at most one distinct slot for that Group, so several receipt transactions can touch the same Group row. The relative costs of listener queueing, session validation and those updates still need measurement. [Per-trial measurements and aborted attempts](samples/metaserver/5f54c94-writer-seal-capacity.csv)

### Sizing the cluster

With 128 SSDs sustaining 3 GiB/s of physical writes each, full-stripe EC 4+2 has an ideal user rate of 256 GiB/s. A 4 GiB Blob fills 16 Groups of 256 MiB and produces 128 physical Creates and 128 Seal receipts, including the two redo Chunks per Group. Thus MS must publish 1,024 Group records and retire 8,192 receipts each second, while handling 64 Blob creates and closes per second. The 16-Group grant allows one healthy Close to publish all 16 Groups together. These record counts are independent of how many fit into one RPC or transaction. At a separate target of 3 GiB/s of user writes across the entire cluster, the same calculation gives 0.75 Blobs, 12 Groups and 96 Seals per second.

| Layer | 256 GiB/s target | Measured or configured on this revision |
|---|---:|---|
| SDK payload | 524,288 logical 512 KiB Appends/s | One SDK with eight writers reached 4.18 GiB/s Append and 4.06 GiB/s Create through Close with RAM-backed CS payloads. Linear extrapolation gives 64 independent SDK instances for the full lifecycle. Multi-SDK scaling remains to be measured. |
| MS foreground | 64 four-GiB Blobs/s | 31.61 Blobs/s on the best repeatable extended writer-assisted workload tested, 49.4% of target. |
| MS fully drained | 1,024 Groups/s and 8,192 Seals/s | 395 Groups/s and 3,158 Seals/s in the same workload, 38.5% of target. Its metadata work rate corresponds to 98.7 GiB/s of logical writes. This fixture transferred no Blob payload. |
| CS write admission | 3,072 MiB/s of encoded payload per SSD | The default per-CS 500 MiB/s limits ideal aggregate user throughput to 41.7 GiB/s. Benchmark a higher per-disk limit with foreground and repair traffic before choosing a deployment setting. |
| Physical path | 48 GiB/s of incoming encoded payload per host on average | With remote writers this requires about 412 Gbit/s per host before network overhead. A 512 KiB stripe produces six 128 KiB unit payloads. A 256 KiB stripe produces six 64 KiB payloads and has the same Group rate. Actual device request sizes depend on coalescing and page layout. |

At least nine eligible storage nodes are needed to continue allocating eight-distinct-node Groups after losing one host. The eight-host trial topology has 1 PiB of raw capacity. A 1 EiB raw deployment at 128 TiB per host would have 8,192 storage hosts. A bandwidth test on the smaller set cannot validate that catalog size or failure behavior. [Placement and device assumptions](#single-ms-uaw4-2) · [Single-SDK payload measurements](blob-foreground.md#concurrent-writers) · [CS admission defaults](../../include/kyte/admission.h)

For the next control-plane test, measure the time spent waiting for an MS worker, validating the RS disk session, and committing each receipt batch. Compare bounded receipt concurrency and Group-update contention while keeping foreground callers and the same shared PostgreSQL primary under load. The nominal gate is 64 completed Blob lifecycles/s and 8,192 durable Seals/s with bounded oldest ticket age and no foreground timeouts. The headroom test doubles both rates, then removes an MS and repeats at nominal load. [Disk session validation](../../src/metaserver/replicas.cc) · [Receipt transaction](../../src/metaserver/unit_receipts.cc)

```sh
# Use a writable disk-backed directory for PostgreSQL.
KYTE_TEST_PG_DATA_ROOT="$PG_DATA_ROOT" python3 tests/benchmarks/metaserver_node_postgres.py \
  --build "$BUILD_DIR" --output writer-seals.csv --workload writer-seals --clients 16 --blobs 384 \
  --stripe-kib 512 --physical-workers 16 --group-window 64 --expected-mib 0 --rounds 3
```

<a id="single-pass-group-publication"></a>

## Single-pass private Group publication at Close

On 2026-11-30 (UTC+8), `ec1f489` and `2f97550` ran on the same 32-vCPU Linux host with Clang 16, libc++ and disk-backed PostgreSQL 15.19. Each trial started a fresh database with fsync, full-page writes and synchronous commit enabled. One real RS and one MS served 32 concurrent writers with eight SQL connections and 16 physical workers. The Chunk control adapter supplied full writer evidence and immediate healthy Seal receipts. Each trial closed 96 four-GiB Blobs with 64 MiB physical Chunks, EC_UAW 4+2 and 512 KiB stripes. The driver verified the final EOFs, 1,536 Groups, 12,288 durable slot receipts and the released writer grants. Run order varied across three trials per revision and size hint. [Driver](../../tests/benchmarks/metaserver_node_bench.cc) · [Twelve individual trials](samples/metaserver/2f97550-group-publication.csv)

| Size hint | Version | Foreground Blobs/s | Close P50 (ms) | Close P99 (ms) | Committed Seals/s |
|---|---|---:|---:|---:|---:|
| Default, 16 fresh Groups | ec1f489 | 63.69 | 211.10 | 808.74 | 457.81 |
| Default, 16 fresh Groups | 2f97550 | 66.30 | 189.41 | 830.36 | 451.82 |
| 512 MiB, 2 staged and 14 fresh | ec1f489 | 59.51 | 196.07 | 670.65 | 460.16 |
| 512 MiB, 2 staged and 14 fresh | 2f97550 | 65.99 | 188.68 | 620.90 | 468.37 |

Values are medians of the three trial statistics. With the default grant, one Close already carried all 16 Groups in one RPC and one catalog transaction. The update reduces the Group-body SQL from two batch reads and two batch writes to one of each. Mappings, reverse bindings and independent Seal tickets still commit in that transaction. At the default hint, median foreground throughput rose 4.1% and Close P50 fell 10.3%. Each trial had 96 Close calls. The median P99 rose 2.7%, with overlapping trial ranges. A 512 MiB hint forced one early refill and increased foreground throughput by 10.9% after the change.

Physical completion stayed within 2% of the baseline in both workloads. At the default hint the new version still had a median 12,165 of 12,288 Seals pending when foreground work finished. The coordinator recorded a median 20.47 seconds in claiming work and 5.78 seconds in reporting completion per run. These counters include database round trips and waiting. The benchmark measures catalog capacity with an immediate CS adapter. For the separate question of sending physical Seals from the writer, see the [four-disk transport measurements](#batched-physical-seal) and [delegation proposal](../todos/metaserver-contention.md#sdk-execution-of-physical-seal-after-close).

A PostgreSQL regression submitted a bad receipt for Group 17 and checked from a second MS connection that the first page left zero mappings and zero physical tickets. After correcting the receipt, it discarded the database COMMIT reply and replayed Close on the peer. The peer observed exactly 17 mappings and 51 replica Seal tickets. [PostgreSQL regression](../../tests/ut/postgres_metastore_test.cc)

To reproduce each arm, build `metaserver_node_bench` and `kytestore_rootserver` at the indicated revision, then run the command below with a fresh output filename. Use `--expected-mib 512` for the early-refill arm.

```sh
KYTE_TEST_PG_DATA_ROOT="$PG_SCRATCH" python3 tests/benchmarks/metaserver_node_postgres.py \
  --build "$BUILD" --output "$RESULT_CSV" --workload mixed --clients 32 --blobs 96 \
  --stripe-kib 512 --physical-workers 16 --group-window 64 --expected-mib 0 --rounds 3
```

<a id="adaptive-group-reservation"></a>

## Concurrent writer Group reservations and physical Seal capacity

On 2026-11-30 (UTC+8), runtime `e15f2f5` and driver `f1c2ab6` ran on a single 32-vCPU host with Clang 16, libc++ and release settings. The main-based review commit `79e307d` contains the same runtime. A shared SDK control client drove 32 concurrent writers against one MS with four foreground RPC workers, eight SQL connections and one real RS advertising 128 disks on eight nodes. PostgreSQL 15.19 used disk-backed storage, 32 MiB shared buffers, fsync, full-page writes and synchronous commit. Fresh databases and rotated run order were used for three trials per setting.

Each mixed trial created 96 four-GiB Blobs with 64 MiB physical Chunks, EC_UAW 4+2 and 512 KiB stripes. Each Blob filled 16 Groups and closed once. The physical adapter supplied immediate healthy CS responses and full-Group writer evidence. MS still had to place each Group, validate receipts, publish mappings, claim every Seal task and commit each physical receipt. Timing for full completion starts at the first Create and ends at the last durable Seal. An independent check then verified final EOF, all 1,536 Groups, all 12,288 receipts and the absence of private grants. Values below are medians of three individual trial statistics. [Benchmark driver](../../tests/benchmarks/metaserver_node_bench.cc) · [All timed samples](samples/metaserver/f1c2ab6-adaptive-grants-ms.csv) · [Worker counters](samples/metaserver/f1c2ab6-adaptive-grants-worker.csv)

| Writer policy and physical workers | Refills per Blob | Foreground Blobs/s | Open P50 (ms) | Close P50 / P99 (ms) | Pending Seals after writers finished | Completed Groups/s | Committed Seals/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Per-Group publication, 16 | 0 | 39.13 | 16.36 | 15.11 / 66.45 | 11,157 | 82.95 | 663.60 |
| Adaptive 4 GiB horizon, 16 | 0 | 62.03 | 44.38 | 200.49 / 828.71 | 12,080 | 57.23 | 457.86 |
| Adaptive 512 MiB hint, 16 | 1 | 64.60 | 35.73 | 181.55 / 633.76 | 12,103 | 59.41 | 475.27 |
| Adaptive 4 GiB horizon, 32 | 0 | 63.77 | 41.38 | 239.52 / 676.00 | 11,925 | 114.65 | 917.22 |

At 16 workers, the four-GiB grant changed foreground throughput by +58.5% and fully drained receipt throughput by -31.0%. The per-Group writer makes 15 successor Prepare calls and 16 Commit calls per Blob. The four-GiB grant avoids all 31. The underestimated hint uses one refill. All three policies still generate 128 independent durable physical receipts. With 32 physical workers the four-GiB grant completed 2.00 times the 16-worker receipt rate.

The 16-worker adaptive trials accumulated median stage times of 19.98 s for claims, 5.96 s for reports and 0.034 s across the immediate physical calls. These elapsed counters include SQL and scheduling. The coordinator reports each completed batch before issuing the next claim. Measure due-index scanning, distinct Group fetches, claim rewrites, SQL lock waits and commit time separately to target the largest contributor. [Physical coordinator](../../src/metaserver/background/physical_worker.cc) · [Claim transaction](../../src/metaserver/maintenance.cc) · [Receipt transaction](../../src/metaserver/unit_receipts.cc)

For a four-GiB UAW Blob, a healthy Close publishes 16 mappings, 128 reverse unit bindings and three task/index rows per physical Seal, totaling 528 inserted logical records plus Group, Blob and operation updates. SQL already batches the rows. Fresh receipts first pass through StagePrivate and then SealStaged reads and saves those same Groups in the same transaction. A candidate change would validate and finalize each newly confirmed Group once during a publishing barrier, retaining private staging on a refill and atomic visibility for the entire barrier. [Private publication](../../src/metaserver/private_groups.cc)

The phased workload used only 512 MiB of each four-GiB Blob and synchronized the 32 callers between operations. Both arms issued zero refill calls and verified 1,536 physical receipts per trial.

| Size hint for 512 MiB actually written | Assigned / unopened Groups per Blob | Open P50 (ms) | Close P50 (ms) | Committed Seals/s |
|---|---:|---:|---:|---:|
| Omitted | 16 / 14 | 29.01 | 52.38 | 662.29 |
| 512 MiB | 2 / 0 | 23.28 | 40.58 | 615.35 |

A full four-GiB Blob at 3 GiB/s of aggregate logical payload needs 0.75 Blobs/s, 12 Groups/s and 96 physical Seal receipts/s. The 16-worker adaptive result provides 4.77 times that receipt rate in this control-plane workload. At the separate 256 GiB/s sizing target, demand reaches 8,192 receipts/s, or 17.89 times the measured rate. Real device and network service times, periodic Sync, degraded operation and multi-MS scaling require separate measurements. The SDK creates physical Chunks at first use.


The separate Clang/libc++ validation passed all 72 unit cases, the five chaos suites and installed C and C++ examples. The real SPDK AIO flow verified byte-for-byte takeover with an interrupted UAW writer and a suspended disk. Of the 14 process-level cluster chaos scenarios, nine ran with adaptive writers and five retained per-Group publication to observe active mappings. The benchmark itself substitutes ready physical receipts.

<a id="batched-physical-seal"></a>

## Batched physical Seal and disk client reuse

On 2026-11-30 (UTC+8), the experimental branch at `73fa787` ran the same single-MS workload as `1cbecd1` on the same 32-vCPU VM. The MS used four foreground RPC workers, eight PostgreSQL connections and 16 physical execution lanes. The disk-backed PostgreSQL 15.19 primary used synchronous commit, fsync and full-page writes. One real RS advertised 128 disk identities on eight nodes. The simulated CS returned a valid receipt immediately. The benchmark verified the final EOF and every durable slot after draining the catalog. Each entry is the median of three fresh catalogs with 32 clients, 96 four-GiB Blobs, 1,536 Groups and 12,288 physical receipts per trial. [Baseline](#single-ms-uaw4-2) · [Trial data](samples/metaserver/73fa787-seal-pipeline.csv)

| Completion boundary | Target/s | Baseline, 512 KiB | Batched, 512 KiB | Batched, 256 KiB |
|---|---:|---:|---:|---:|
| Foreground four-GiB Blob lifecycles | 64 | 40.24 | 40.18 | 39.76 |
| Groups with all eight physical receipts | 1,024 | 23.46 | 81.76 | 86.04 |
| Committed physical receipts from first Create through final drain | 8,192 | 187.68 | 654.10 | 688.33 |
| Physical receipts during backlog drain alone | 8,192 | 190.74 | 681.54 | 724.33 |

The default worker improved complete physical receipt throughput by 3.49× at 512 KiB. It reached 7.98% of target, equivalent to 20.44 GiB/s of logical writes under the sizing assumptions. Group size stays at 256 MiB under both stripe sizes. The 512 KiB trials left 11,000 or more tickets at the final foreground response. Across these trials the claim stage took 12.98–13.54 s and reporting took 4.77–5.25 s. Approximately 8.2 physical receipts were committed per successful batch. These counters measure time in the coordinator, including SQL execution and waits. They do not isolate PostgreSQL disk latency. Distributed scaling on a shared primary is unmeasured. [Stage counters](samples/metaserver/73fa787-seal-stages.csv)

Using the same foreground configuration and 512 KiB stripes, setting `--physical-workers=32` raised the median to **1,130 receipts/s** and 141.25 Groups/s, with 38.72 foreground Blobs/s. The drain-only rate was 1,204 receipts/s. That is 1.73× the default worker throughput and 13.8% of the target, leaving a 7.25× gap. Each trial verified all 12,288 receipts. This is a control-plane comparison with an immediate CS response. Validate the larger pool against real target disks before changing the default. Reproduce with the node runner's `--physical-workers 32` option. [32-lane comparison](samples/metaserver/ab5b345-seal-workers32.csv)

The bound adapter used two shared Photon threads and four connections for 128 operations on four real SPDK AIO ChunkServers. It recorded 124 cache hits. Throughput varied by operation and depth. In a separate three-replica trial, MS committed both healthy Seal receipts while the remaining CS was suspended. Its receipt committed 26 ms after that CS resumed. [Connection samples](samples/metaserver/73fa787-seal-transport.csv) · [Outage sample](samples/metaserver/73fa787-seal-outage.csv) · [Runner](../../tests/benchmarks/metaserver_seal_aio.py)

<a id="single-ms-uaw4-2"></a>

## One MS serving the EC_UAW 4+2 write budget

On 2026-11-30 (UTC+8), one networked MS ran its default four RPC workers, eight-connection foreground PostgreSQL pool and one physical worker. The benchmark used Release Clang 16 and libc++ on the 32-vCPU Xeon Platinum 8582C VM. The MS and a private PostgreSQL 15.19 primary shared the host. PostgreSQL used disk-backed ext4, 32 MiB shared buffers, fsync, full-page writes and synchronous commit. One local RS advertised eight nodes with 16 disk identities each. The SDK control client discovered the sole MS through RS and sent production RPCs over loopback. Lifecycle, ticket scheduling and receipt validation ran through the normal MS host. The simulated CS supplied allocation and Append evidence and returned valid Seal receipts immediately. Device bandwidth, data transfer and waits for CS are excluded. [Benchmark driver](../../tests/benchmarks/metaserver_node_bench.cc) · [Raw samples](samples/metaserver/1cbecd1-single-ms-uaw4-2.csv)

The target is 256 GiB/s of sequential, full-stripe logical writes to 4 GiB Blobs. A 64 MiB physical Chunk and four data units give 256 MiB per Group for either 256 or 512 KiB stripes. A Blob uses 16 Groups, 15 explicit preparations and 128 physical unit Seals, including 32 redo unit Seals. Each foreground RPC rate below is the median of three fresh-catalog trials with 32 SDK clients, 160 independent Blobs per trial and 512 KiB stripes. Phases exercise one foreground method at a time while the normal MS maintenance threads continue running. [Capacity calculation](#uaw4-2-capacity)

| Operation | Required/s | One MS/s | Measured / required |
|---|---:|---:|---:|
| CreateBlob | 64 | 1,455 | 22.7× |
| CreateSession | 64 | 1,313 | 20.5× |
| OpenWrite, including the first private Group | 64 | 1,224 | 19.1× |
| Publish the first Group | 64 | 2,130 | 33.3× |
| Prepare a successor | 960 | 2,319 | 2.42× |
| Publish a successor and enqueue predecessor Seal work | 960 | 1,174 | 1.22× |
| CloseWriter and enqueue final Seal work | 64 | 1,133 | 17.7× |
| EndSession | 64 | 2,122 | 33.2× |

In the mixed trials, 32 SDK clients created, opened, filled and closed 96 Blobs, including all 16 publications per Blob. Timing continued until the ready index was empty. The driver then verified the final EOF of every Blob and the durable receipt of each of its eight slots per Group. All three trials closed 1,536 Groups and recorded 12,288 physical Seals apiece. Across all 15 trials, 64,512 unit receipts were verified. There were no routine checkins, explicit Sync calls or recovery work in this workload.

| Completion boundary | Required/s | One MS/s | Required / measured |
|---|---:|---:|---:|
| All foreground lifecycle RPCs for one full Blob, through EndSession | 64 Blobs | 40.24 Blobs | 1.59× |
| All Groups published and all associated Seal receipts committed | 1,024 Groups | 23.46 Groups | 43.6× |
| Physical unit Seal receipts, from the first Create through complete drain | 8,192 Seals | 187.7 Seals | 43.6× |

The foreground-only completion rate corresponds to 161.0 GiB/s of logical space. Including background completion gives 5.87 GiB/s, or 2.29% of target. At the last foreground response, 11,915–12,037 of 12,288 unit tickets remained in the ready index (including active claims). The subsequent drain alone ran at 190.7 units/s. The three mixed measurement windows lasted 63.2–65.6 seconds. The complete-drain rate is a capacity estimate for this finite workload. These trials do not establish linear scaling of multiple MS instances on a shared primary. [Physical work loop](../../src/metaserver/metaserver.cc) · [Claim and receipt transactions](../../src/metaserver/maintenance.cc)

Three additional 16-Blob mixed runs for each of the two stripe sizes confirmed the same 2,048 sealed units per run. To repeat the 96-Blob experiment, set `KYTE_TEST_PG_DATA_ROOT` to a directory on the intended database device. Build the `metaserver_node_bench` and `kytestore_rootserver` targets. Run `python3 tests/benchmarks/metaserver_node_postgres.py --build BUILD --output results.csv --workload mixed --clients 32 --blobs 96 --stripe-kib 512`. The runner provisions its own local PG and RS. Use `--workload phases --blobs 160` for the per-operation table. [Runner](../../tests/benchmarks/metaserver_node_postgres.py)

<a id="uaw4-2-capacity"></a>

## MS capacity for eight hosts running EC_UAW 4+2

On 2026-11-30 (UTC+8), benchmark revision `5f3cd2f` used MS runtime `a5c86c1`, PostgreSQL schema 15 and the same disk-backed host and durability settings as the [group decision experiment](#group-local-decisions). Two foreground MS service instances shared one real PostgreSQL primary. The mock RS advertised eight different nodes with 16 disks each. The mock CS supplied UID, progress and Seal evidence. An 8 TiB drive size is an input to the capacity estimate. The test exchanged catalog records without writing 4 GiB per Blob to storage devices.

The driver ran `metaserver_group_bench uaw4_2 CALLERS 128 --drain-seals` on a fresh catalog three times at both 8 and 32 callers. It checked the read map and replayed publication on the peer, then drained all 1,040 Seal tickets (including two warmup writers) through one production MS worker per run. All 6,240 unit Seals had durable receipts and the ready queues emptied. Phases ran separately. A real disk Seal, RS lookup over the network and simultaneous background/foreground database load will affect these rates. [Driver](../../tests/benchmarks/metaserver_group_bench.cc) · [Six trials](samples/metaserver/5f3cd2f-uaw4-2-capacity.csv)

| Metadata operation | 8 callers, calls/s | P99 | 32 callers, calls/s | P99 |
|---|---:|---:|---:|---:|
| OpenWrite, including first private group | 925 | 136 ms | 69 | 1,860 ms |
| Publish the first group | 2,470 | 11.3 ms | 3,969 | 19.2 ms |
| Prepare a successor | 2,227 | 15.1 ms | 3,641 | 30.0 ms |
| Publish a successor and enqueue predecessor Seal work | 1,181 | 27.1 ms | 1,655 | 51.2 ms |

Values are medians of three per-run measurements. OpenWrite at 32 callers reproduced at 68–70/s, with P99 between 1.83 and 1.88 s. Its delay is unresolved. The physical worker claims and records one ticket at a time. Across the six drains it completed a median 131 unit Seals/s (range 102–208/s), with median run P99 of 15.0 ms. A live worker also consults CS state and issues the physical Seal when needed. [Worker scheduler](../../src/metaserver/metaserver.cc) · [Claim and receipt](../../src/metaserver/maintenance.cc) · [Physical control path](../../src/metaserver/chunk_control.cc)

### Work generated by sustained writes

The sizing input is **3 GiB/s per SSD at a physical I/O size of 512 KiB**, or 6,144 IOPS per drive. Eight hosts with 16 drives each would supply 384 GiB/s of aggregate raw bandwidth at that operating point. The metadata benchmark above measures MS service rates. The device bandwidth is an assumption.

Assume healthy, sequential, stripe-aligned 512 KiB Appends that fill 4 GiB Blobs, with one writer open/close per Blob and no explicit Sync in between. A physical unit holds 64 MiB. The group contains four data units, two parity units and two redo units on different nodes. Each full 512 KiB stripe writes six 128 KiB packets. Both redo units are allocated and sealed, and receive no tail payload in this workload. Each group holds 256 MiB of user data and each Blob fills 16 groups. The SDK opens its first group with OpenWrite, prepares 15 successors, publishes 16 groups and closes the final one. A full Blob generates 128 physical Create operations and 128 Seal tickets. Different I/O boundaries, redo traffic, early Close, faults and low utilization change these ratios. [Group capacity](../../src/metaserver/groups.cc) · [Stripe encoding](../../src/sdk/stripe_encoder.cc) · [Seal scheduling](../../src/metaserver/lifecycle.cc)

| Target rate | Ideal raw disk payload | User payload | Full Blobs/s | Explicit successor Prepare/s | All group publications/s | Physical CS Creates/s | MS Seal completions/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 128 drives at 3 GiB/s each | 384 GiB/s | 256 GiB/s | 64 | 960 | 1,024 | 8,192 | 8,192 |
| Reference load of 3 GiB/s across all writers | 4.5 GiB/s | 3 GiB/s | 0.75 | 11.25 | 12 | 96 | 96 |

For every GiB/s of logical write bandwidth, budget four group publications and 32 unit Seals per second. A complete 4 GiB Blob uses 36 foreground lifecycle calls, counting CreateBlob, CreateSession, OpenWrite, Prepare, Commit, CloseWriter and EndSession. At the 3 GiB/s logical reference load this is 27 calls/s. The 6,144 per-second Appends in this example use the CS data path. Changed active writers can check in roughly once per second. The default 60-second session renews around each twentieth second, and 128 disk heartbeats every 60 seconds add about 2.1 MS calls/s. With 32 continuously active writers that is approximately 63 MS control calls/s before work claims, receipts, explicit Sync or reader opens. The background Seal rate alone accounts for around 192 additional database transactions per second for claims and receipts. [SDK sessions](../../src/sdk/blob_sessions.cc) · [Group open](../../src/sdk/blob_io.cc) · [Session lifetime](../../include/kyte/meta/service.h)

At the 256 GiB/s logical ceiling, a 512 KiB SDK Append workload generates 524,288 Appends/s on the data path. MS receives about 2,304 foreground lifecycle calls/s before progress reports and renewals. Seal claims and receipts alone require about 16,384 successful catalog transactions/s. A mixed-load acceptance test at twice the nominal MS load should sustain 2,048 group publications/s alongside 16,384 completed physical Seals/s. Track publication P99, oldest eligible Seal age and queue growth together. Repeat at nominal throughput after losing one MS. The lower 3 GiB/s logical reference load requires 24 publications/s and 192 Seal completions/s for the same headroom. [Worker scheduler](../../src/metaserver/metaserver.cc) · [Claim and receipt](../../src/metaserver/maintenance.cc)

The drive test uses 512 KiB physical requests, while a 512 KiB logical stripe produces 128 KiB per formal unit. Verify sustained bandwidth at the packet sizes and queue depth seen by CS, including any cross-stripe merging. The default per-CS write limit of 500 MiB/s caps 128 disks at 62.5 GiB/s of admitted CS writes, equivalent to at most 41.7 GiB/s of logical full-stripe writes. [CS admission defaults](../../include/kyte/admission.h)

Eight healthy nodes exactly satisfy the eight-node placement rule for this geometry. Losing one host prevents fresh group allocation until an eighth eligible node is available. Additional SSDs on the seven remaining machines cannot supply the missing failure domain. [Placement policy](../../src/metaserver/placement.cc)

<a id="group-local-decisions"></a>

## Group-local lifecycle revisions during successor rotation

On 2026-11-30 (UTC+8), the baseline at `e3c28ae` used one namespace-wide lifecycle counter. Candidate `a5c86c1` (PG schema 15) persisted the counter on each logical Group row. A new Group starts at zero. Its first Seal can use revision 1 even if other groups have already issued revision 1. Repair authority includes the namespace and Group ID. A lifecycle decision and its tickets commit together. [Contract](../publish/metaserver.md#group-decision-revisions) · [Regression cases](../../tests/ut/metaserver_group_decision_test.cc)

### Rotation throughput

Two independent MS service instances used separate connection pools against PostgreSQL 15.19 on local disk-backed ext4. The 32-vCPU Xeon Platinum 8582C VM ran Release Clang 16 with libc++. PostgreSQL used 32 MiB shared buffers with fsync, full-page writes and synchronous commit enabled. Each caller owned its own Blob. A full predecessor, warm ID ranges and cached placement exercise a healthy successor rotation. Each unit has 64 MiB capacity and both EC cases use a 512 KiB stripe. RS discovery and CS Create evidence came from the test fixture. The driver checked the published read map, EOF, Seal work and replay by the other MS. [Benchmark driver](../../tests/benchmarks/metaserver_group_bench.cc)

The table gives the median of per-run rates and per-run P99s. UAW has five alternating baseline/candidate pairs per concurrency with 192 calls per arm at 1 and 8 callers and 224 at 32. The other layouts have three pairs of 192 calls. Each arm used a fresh database. A timed phase includes database retries. CS allocation, data transfer and instrumentation are outside these timing windows. [Per-run throughput and latency](samples/metaserver/a5c86c1-group-decisions-trials.csv)

| Layout | Callers | Prepare/s before → after | Commit/s before → after | Commit P99 before → after | Commit retries per run before → after |
|---|---:|---:|---:|---:|---:|
| EC_UAW 8+3 | 1 | 420 → 320 | 210 → 239 | 11.3 → 9.8 ms | 0 → 0 |
| EC_UAW 8+3 | 8 | 2,401 → 2,499 | 306 → 1,096 | 259.7 → 32.2 ms | 916 → 177 |
| EC_UAW 8+3 | 32 | 5,600 → 5,647 | 310 → 1,874 | 462.8 → 60.1 ms | 5,441 → 513 |
| EC_AW 8+3 | 8 | 2,404 → 2,233 | 383 → 1,079 | 181.7 → 34.5 ms | 842 → 203 |
| Replica 3 | 8 | 2,753 → 2,187 | 444 → 1,535 | 181.0 → 23.2 ms | 754 → 110 |

At 32 callers, UAW publications reached 6.05 times the baseline rate. The median publication P99 fell by 87%. Prepare retained all 14 commands and showed mixed rates. In particular, single-caller UAW and eight-caller Replica Prepare were 24% and 21% lower in this set. PostgreSQL serialization retries remain observable after removing the counter. In the instrumented 32-caller candidate runs, 576 publications had 1,418 serialization failures, 575 of which surfaced at a Group upsert. The failing statement identifies where PostgreSQL detected a conflict. It does not identify the transaction on the other side. [Command traces](samples/metaserver/a5c86c1-group-decisions-traces.csv)

Four additional balanced-order A/B pairs ran on the same host after local CI finished, with 384 calls per arm. Single-caller UAW Prepare again slowed from 401 to 295/s (P99 6.95 to 7.79 ms), while Commit rose from 204 to 236/s. Eight-caller Replica Prepare moved from 3,475 to 3,362/s (−3.3%, P99 7.55 to 7.35 ms), while Commit rose from 455 to 1,962/s. The single-caller UAW Prepare regression reproduced across the two sets. Its cause remains open. [Prepare control trials](samples/metaserver/a5c86c1-group-decisions-prepare-control.csv)

### Commands paid by a healthy rotation

The profiler timed libpq send through result on separate runs. Three trials completed 384 calls per phase at one caller and 576 per phase at 32 callers. Every successful transaction had the shape below. Each number is an MS-to-PG command, including pool reset. The commit path removed both the namespace decision read and its upsert. An independent SDK-to-CS Create boundary separates the two transactions. [Per-command distributions](samples/metaserver/a5c86c1-group-decisions-commands.csv)

| Ordinal | PrepareChunkGroup | CommitChunkGroup |
|---|---|---|
| 1 | Begin a serializable transaction | Same |
| 2 | Verify writable primary and WAL settings, and lock the compatible schema version for sharing | Same |
| 3–4 | Set a savepoint on first mutation, then claim the scoped operation receipt | Same, with this Commit's operation ID |
| 5–8 | Lock/read Blob and Session, sample PG time after lock acquisition and lock/read the predecessor Group | Same, using fresh writer and map state |
| 9 | Strict batch insert of the private Group and its unit reverse bindings (15 rows for UAW 8+3) | Lock and read candidate Group |
| 10 | Save Blob with the prepared Group | Save the predecessor progress validated so far |
| 11 | Save the complete Prepare receipt | Strict batch insert of predecessor Seal tasks and work/ready/GC indexes (42 rows) |
| 12 | Recheck authority and schema | Save the predecessor start in the published map |
| 13 | Durable COMMIT | Save the sealed predecessor and its new decision revision together |
| 14 | Reset the pooled connection | Save the active candidate with its physical UIDs and adopted bytes |
| 15–16 | | Switch the Blob to its new group and save the Commit receipt |
| 17–19 | | Recheck authority and schema, durable COMMIT, then reset the connection |

Median times below cover successful transactions from submission of BEGIN through completion of DISCARD ALL. Prefix time includes the first eight commands and the application work between them. The authority column sums the two authority queries within each transaction before taking the median. A SQL COMMIT timing includes the database exchange and any synchronous durability wait. The trace does not separate device flush time.

| Callers | Phase | Whole SQL transaction and reset | First eight commands | Two authority queries | SAVEPOINT | COMMIT |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Prepare | 2,669 µs | 992 µs | 373 µs | 33 µs | 548 µs |
| 1 | Commit | 5,351 µs | 1,641 µs | 520 µs | 63 µs | 854 µs |
| 32 | Prepare | 2,621 µs | 862 µs | 374 µs | 38 µs | 778 µs |
| 32 | Commit | 4,121 µs | 897 µs | 393 µs | 39 µs | 780 µs |

A real PostgreSQL regression changes synchronous_commit after business writes start. The final authority check rejects the transaction and the candidate stays private. Another regression submits an invalid candidate UID after tentative predecessor progress. The service rolls back to the savepoint, persists the rejection and returns the same rejection when the other MS retries. Dropping the successful COMMIT reply separately exercises durable success replay. These cases bound future attempts to combine SQL commands. [PostgreSQL tests](../../tests/ut/postgres_metastore_test.cc) · [PostgreSQL savepoints](https://www.postgresql.org/docs/15/sql-savepoint.html)

<a id="postgres-group-command-audit"></a>

## PostgreSQL commands inside a successor rotation

Measured on 2026-11-30 (UTC+8) at `eccb04b` (runtime code `e3c28ae`, PG schema 14). Two MS service instances used independent connection pools against PostgreSQL 15.19 on the same 32-vCPU Xeon Platinum 8582C VM. The database was on disk-backed ext4, with 32 MiB shared buffers, 8 KiB blocks, fsync, full-page writes and synchronous commit. The Release build used Clang 16 and libc++. Each writer owned a separate Blob and session. The predecessor was full, the placement snapshot and ID ranges were warm, each physical unit had 64 MiB capacity, and the 8+3 EC geometry used a 512 KiB stripe. [Benchmark driver](../../tests/benchmarks/metaserver_group_bench.cc)

**Prepare** registers a private successor. **Commit** publishes its verified physical bindings and seals the predecessor in the same transaction as the map switch. Between them, the SDK contacts the candidate CS disks in parallel. A CS reserves local capacity, creates the instance and its header, persists the Create journal record, and returns the local UID. The database benchmark supplies placement and CS receipts through fixtures. Physical allocation, SDK networking, and Append within an active group are outside the timings. OpenWrite with the first candidate and Commit with no predecessor follow shorter, different paths. [SDK unit creation](../../src/sdk/blob_io.cc) · [CS Create](../../src/chunkserver/local_chunk.cc) · [First group counts](#optimistic-successor-prepare)

### Commands on a successful first attempt

Each ordinal below is one client-to-PostgreSQL command, through return of the connection to the pool. Each phase has one durable transaction. Business keys use the primary key `(namespace_id, record_key)` in `ms_records`. A locking point read uses `SELECT body … FOR UPDATE`. An upsert uses `INSERT … ON CONFLICT(namespace_id,record_key) DO UPDATE SET body=excluded.body`. A strict batch insert raises an error if a supposedly new key already exists. [PostgreSQL transaction boundary and row access](../../src/metaserver/sql/store.cc) · [Operation receipt](../../src/metaserver/service.cc)

| Ordinal in both phases | PostgreSQL command | Purpose |
|---:|---|---|
| 1 | `BEGIN ISOLATION LEVEL SERIALIZABLE` | Start the metadata decision. |
| 2 | One `SELECT` of primary and WAL settings, with a subquery on `kyte_schema_versions … FOR SHARE` | Verify write authority, fsync, full-page writes and synchronous commit. Pin the compatible schema until transaction end. |
| 3 | `SAVEPOINT kyte_changes` | Allow a definitive business rejection to discard speculative changes and persist a replayable rejection. |
| 4 | Insert the pending Operation receipt `ON CONFLICT DO NOTHING` | Claim the caller's operation ID under this Blob. A competing claim follows the replay path. |
| 5 | Lock and read Blob | Obtain the active and prepared group IDs, writer epoch, prefix and map version. |
| 6 | Lock and read Session | Check ownership and session liveness. |
| 7 | `SELECT … statement_timestamp()` | Sample PG time after the prior row reads have returned. MS caches this time for the transaction. |
| 8 | Lock and read predecessor Group | Match the caller's predecessor against the current active group. Subsequent reads of this key use the transaction cache. |

| Prepare ordinal | PostgreSQL command | Purpose |
|---:|---|---|
| 9 | One strict multi-row `INSERT` of Physical bindings and the prepared Group | Register the destination slots and creation tag. Placement selection and taking IDs from the local MS range use no SQL on this path. |
| 10 | Upsert Blob | Set the private `prepared` pointer and advance the next group ordinal. |
| 11 | Upsert Operation | Record the exact candidate, predecessor and creation tag for retries. |
| 12 | Repeat the primary, WAL and schema check | Verify authority after business work and any lock waits. |
| 13 | `COMMIT` | Make the private plan and its receipt durable together. |
| 14 | `DISCARD ALL` | Reset the leased connection before pool reuse. |

| Commit ordinal | PostgreSQL command | Purpose |
|---:|---|---|
| 9 | Lock and read the prepared Group | Check the candidate identity against the Blob and request. |
| 10 | Upsert predecessor Group | Store the writer's validated progress in the transaction. This intermediate version is overwritten at step 15. |
| 11 | Lock and read `Sequence(0, 0, "decision")` | Obtain the last lifecycle revision in this namespace. All Blobs use this key. |
| 12 | Upsert the incremented Sequence | Commit or roll back the revision with the decision. |
| 13 | One strict multi-row `INSERT` of Seal tasks and their indexes | Insert one Work, one Ready and one GcMember entry per slot. Workers send the physical Seal RPCs after publication. |
| 14 | Upsert Mapping | Bind the predecessor's absolute Blob start to its logical group ID. |
| 15 | Upsert predecessor Group | Store the final Sealed state, mapped and seal lengths, seal time and revision. |
| 16 | Upsert candidate Group | Publish Active state, actual start, adopted length and bound unit UIDs or verified UAW proof. |
| 17 | Upsert Blob | Switch `active`, clear `prepared`, advance the sealed prefix and map version. |
| 18 | Upsert Operation | Persist the published plan, append offset and map version for replay. |
| 19 | Repeat the primary, WAL and schema check | Verify authority immediately before the decision commits. |
| 20 | `COMMIT` | Publish the entire map switch, Seal work and result atomically. |
| 21 | `DISCARD ALL` | Return the cleaned connection to the pool. |

MS also checks the writer's reported EOF, the candidate UID count, and UAW suffix coverage and digest as applicable. These checks execute in the service between the listed database commands. On a cold Prepare, MS releases its transaction before waiting for discovery or Chunk IDs and revalidates on re-entry. Replayed operations, an empty predecessor, frozen or damaged slots and suffix adoption can take different paths. [Group operations](../../src/metaserver/groups.cc) · [Seal](../../src/metaserver/lifecycle.cc) · [Work indexes](../../src/metaserver/maintenance.cc)

| Layout | Physical CS targets | Rows in Prepare #9 | Rows in Commit #13 | Predecessor body bytes per write at Commit #10 and #15 |
|---|---:|---:|---:|---:|
| Replica 3 | 3 | 2 | 9 | 503 |
| EC_AW 8+3 | 11 | 12 | 33 | 1,119 |
| EC_UAW 8+3 | 14 | 15 | 42 | 3,378 |

Replica slots share one physical Chunk ID on different disks. Each EC formal or redo slot has its own physical ID. Body bytes are bound binary values in this fixture. PostgreSQL row overhead, indexes, WAL and disk bytes have their own sizes.

### Command time and contention

Three EC_UAW trials per concurrency used 192, 160 and 192 logical rotations per trial at 1, 8 and 32 callers respectively. The probe captured each libpq parameterized query from submission to final result drain on a monotonic clock, before writing the trace at exit. Timers include the local socket, scheduling and database execution. Each successful operation matched its receipt, map, EOF and persisted Seal task indexes. Counts of failed attempts matched the benchmark's Busy retries. [Per-command costs](samples/metaserver/e3c28ae-postgres-group-command-costs.csv) · [Per-trial counts and latencies](samples/metaserver/e3c28ae-postgres-group-phase-totals.csv)

| Callers | Completed calls per phase | Prepare calls/s | Commit calls/s | Commit serialization failures | Failures on the decision-key read | PG commands per completed Commit, including retries |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 576 | 268 | 194 | 0 | 0 | 21.0 |
| 8 | 480 | 2,303 | 283 | 2,293 | 2,284 | 83.1 |
| 32 | 576 | 4,807 | 300 | 13,674 | 13,651 | 329.6 |

Throughputs are medians of trial rates. Failure and command counts are pooled over the three runs. At one caller, the pooled command p50 was 144 µs for the intermediate predecessor write, 335 µs for the 42-row Seal batch and 659 µs for the publication COMMIT round trip. At 32 callers, the median interval on a successful attempt from receiving the decision row until receiving COMMIT was 2.00 ms. This interval includes task construction, subsequent SQL and durable commit. The other 23 Commit serialization failures at 32 callers surfaced at a Group upsert. Prepare encountered 470 serialization failures over the same 576 calls and never read the decision key. PostgreSQL can reject a serializable transaction whose snapshot predates a competing update, even if it requests the row lock late. [PostgreSQL serializable isolation](https://www.postgresql.org/docs/15/transaction-iso.html#XACT-SERIALIZABLE)

### Experiments and design implications

Two independent experiments used temporary Release binaries and a fresh database for each trial. Both kept Prepare, physical Create and Commit as distinct steps. The first carried validated predecessor progress in the MS request until the final Seal save, removing the intermediate upsert and extra Group copies. A separate trace of 48 publications per layout confirmed **20 commands** in every successful Commit for Replica, EC_AW and EC_UAW. Prepare still took 14. The second experiment preserved the stock 21-command Commit and changed only the Seal counter key's owner to `1 + blob_id.low % 64`. Its purpose was to measure contention at fixed query count. Counters in different buckets can issue the same number. Only the healthy rollover path used buckets in this diagnostic. Both experiments exercised cross-MS receipt replay, published EOF, read map and ticket-index counts. [Uninstrumented paired trials](samples/metaserver/e3c28ae-postgres-group-experiments.csv)

| Experiment | Callers | Pairs | Commit calls/s, baseline → probe | Throughput change | Commit p99 ms, baseline → probe |
|---|---:|---:|---:|---:|---:|
| Carry progress into final Seal | 1 | 6 | 210 → 223 | +6.5% | 11.6 → 10.4 |
| Carry progress into final Seal | 8 | 6 | 309 → 336 | +8.9% | 260 → 267 |
| Carry progress into final Seal | 32 | 6 | 305 → 338 | +11.0% | 491 → 443 |
| Distribute Seal counter access over 64 keys | 8 | 4 | 317 → 808 | +155.0% | 283 → 36 |
| Distribute Seal counter access over 64 keys | 32 | 4 | 311 → 1,411 | +353.6% | 500 → 73 |

Rates and percent changes use medians of trial rates before rounding. Each pair alternated binary order across rounds. The staging experiment ran 192 operations per phase at 1 and 8 callers and 224 at 32. Five of six pairs favored staging at one caller and all six did at 8 and 32. The counter experiment ran 224 operations per phase at both concurrency levels. All eight pairs favored the partitioned keys. At 8 callers the median call p50 increased from 2.93 to 7.31 ms even as p99 fell. At 32 callers both p50 and p99 fell. An additional 8-caller command trace confirmed 21 commands on each successful attempt in the counter experiment. These two experiments have independent controls and their speedups cannot be added.

**Request identity and decision scope.** For a group mutation the SDK already generates a 128-bit operation ID and retains it across transport retries. MS keys the receipt by namespace, Blob scope and operation ID, and checks the method and arguments on replay. Lifecycle work can originate in MS after that SDK has exited. Its decision revision currently comes from the namespace Sequence row. All 16 `NextDecision(tx)` call sites in this revision operate on a known Group. The inspected consumers match a ticket and target ChunkKey, slot or physical UID, then the relevant stored revision. CS Seal also checks the physical UID, freeze token and exact retained Seal decision. GC locates tickets by Blob, Group and task ID. The inspected paths showed no comparison of revision magnitudes across different groups. [SDK operation ID](../../src/sdk/blob_directory.cc) · [Work completion](../../src/metaserver/maintenance.cc) · [CS Seal](../../src/chunkserver/local_chunk.cc) · [GC ticket validation](../../src/metaserver/metadata_gc.cc)

A candidate production design would use the existing namespace and logical group ID as the stable decision scope, and allocate the next revision on its locked GroupRecord in the transaction that publishes the decision and task records. Zero would remain reserved. The counter would allocate revisions. Existing per-action and per-slot fields would still determine which work is current. A new Trim can have revision 8 while a Seal ticket for revision 7 still matches the recorded Seal. All slots affected by one Seal share its revision and retain separate task IDs. Retrying the same committed request would return the original receipt and revision. Independent groups could both use revision 7. Blob-level ownership and map publication would retain their existing epoch and map checks. A per-Blob revision on the locked Blob row would also isolate unrelated Blobs, at the cost of a shared counter for maintenance on different groups of a single Blob. The 64-bucket result measures the cost of sharing a row. A production group-local counter, the durable record version change, and recovery under writer takeover were outside these experiments.

| Priority | Candidate | Acceptance condition |
|---|---|---|
| 1 | Scope lifecycle revisions to the logical Group. The existing Group write could absorb Commit #11 and #12. | Exercise independent groups using identical numeric revisions, same-group concurrent decisions through two MS instances, the same receipt after a lost COMMIT reply, late worker/CS replies to old bindings, writer takeover, repair and GC after restart. Keep revisions with the stable Group through replacement and audit every path that persists a new revision. |
| 2 | Carry predecessor progress into its final Seal or retirement. | Keep validation, sealed bytes, UAW suffix adoption and the atomic result across empty and nonempty predecessors. The isolated prototype exercised healthy full predecessors. |
| 3 | Batch final upserts. Prepare #10–11 could become one command. Commit #14–18 could become one command after staging the final values. | Preserve exact upsert versus strict-insert behavior, rollback-to-savepoint, receipt replay and transaction cache semantics. The respective savings of one and four commands are estimates. Preserve the already-batched ticket insert. |
| 4 | Consider coalescing a session read with its clock sample, or a clean-session SQL fast path, only after measuring the remaining cost. | Sample time **after** any blocking session read. `statement_timestamp()` represents statement start. A pool shortcut must retain the session cleanup and final schema and primary checks provided by the general path. [PostgreSQL time functions](https://www.postgresql.org/docs/15/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT) · [PostgreSQL DISCARD](https://www.postgresql.org/docs/15/sql-discard.html) |

To repeat the unmodified workload, build `metaserver_group_bench` with PostgreSQL enabled and run it through the fixture below. For individual command counts a PostgreSQL statement log on a separate run also captures transaction control and pool reset. Instrumented time distributions and uninstrumented throughput were measured separately.

```sh
KYTE_TEST_PG_DATA_ROOT="$PG_BENCH_DIR" python3 tests/ut/with_postgres.py \
  python3 tests/ut/postgres_fixture.py build/metaserver_group_bench uaw8_3 32 224
```

<a id="optimistic-successor-prepare"></a>

## Optimistic successor registration

On 2026-11-30 (UTC+8), `metaserver_group_bench` compared `main@43a0ced` with `e3c28ae`. The baseline uses the same sources and build files as `8887acc`. The intervening commit changed documentation. Both used Clang 16.0.6, libc++ and Release on a 32-vCPU Xeon Platinum 8582C VM. PostgreSQL 15.19 used disk-backed ext4, 32 MiB shared buffers, 8 KiB blocks, fsync, synchronous commits and full-page writes. Two production MS service instances had separate connection pools. Each caller rotated a different Blob. The RS directory and CS creation receipts came from fixtures. Units were 64 MiB and EC stripes were 512 KiB. The timer includes database work and retries on serialization conflicts. SDK networking and physical CS Create were exercised separately by the cluster tests. [Benchmark driver](../../tests/benchmarks/metaserver_group_bench.cc)

Four paired rounds alternated the binaries' order and used a fresh database per trial. Each binary ran 96 operations per phase at one caller, 192 at eight and 256 at 32. Each trial checked the published map, adopted EOF, receipt replay through the other MS and the predecessor's Seal work. The table shows median trial throughput and median trial p99 for PrepareChunkGroup. [Individual trials](samples/metaserver/e3c28ae-postgres-prepare.csv)

| Layout | Callers | Main calls/s | Candidate calls/s | Change | Main p99 ms | Candidate p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| EC_UAW 8+3 | 1 | 169 | 413 | +144.7% | 11.59 | 7.72 |
| Replica 3 | 8 | 1,633 | 2,590 | +58.6% | 18.16 | 15.01 |
| EC_AW 8+3 | 8 | 1,539 | 2,477 | +61.0% | 20.37 | 17.12 |
| EC_UAW 8+3 | 8 | 1,524 | 2,503 | +64.3% | 20.23 | 17.14 |
| EC_UAW 8+3 | 32 | 4,373 | 6,088 | +39.2% | 34.65 | 24.52 |

Disk-backed single-caller measurements had the most variation. Six additional alternating pairs at 256 operations per phase measured 191 versus 302 Prepare calls/s (+57.9%) and p99 of 11.42 versus 7.67 ms. One of these six pairs favored main. The corresponding Commit control measured 193 versus 180 calls/s (−6.6%), with individual paired changes from −39% to +60%.

A separate PostgreSQL statement trace followed complete foreground connection uses at one caller. Commands include transaction controls, schema and authority checks, savepoints and connection reset. The CS creation step occurs between Prepare and Commit. Background ID range grants and session creation are outside these counts.

| Healthy operation | Main transactions / commands | Candidate transactions / commands |
|---|---:|---:|
| OpenWrite with first candidate | 2 / 23 | 2 / 23 |
| Commit first group | 1 / 14 | 1 / 14 |
| Prepare successor | 2 / 21 | 1 / 14 |
| Commit successor and schedule predecessor Seal | 1 / 21 | 1 / 21 |
| Total for successor reservation and publication | 3 / 42 | 2 / 35 |

At eight callers, Commit throughput changed by +3.2% for Replica, −1.8% for EC_AW and +0.7% for EC_UAW. At 32 EC_UAW callers, Commit measured 309 versus 312 calls/s. In a separate candidate trace, 4,637 of 4,639 serialization failures in that phase occurred while locking the namespace decision key. To estimate the effect across both MS phases, divide completed rotations by the sum of the observed Prepare and Commit phase durations within each trial. At 32 callers the median was 288.1 versus 297.2 groups/s (+3.2%). This estimate covers MS and PostgreSQL. The SDK also waits for physical CS Create between the measured phases.

The candidate passed all 72 unit cases, five chaos suites and the installed C and C++ SDK examples in local CI. The cluster suite exercised 14 fault scenarios and verified a full readback across two groups at the default 64 MiB unit boundary. The PostgreSQL regression also replayed a lost Prepare COMMIT reply through a second MS and closed the writer while its ID refill was blocked on a row lock. [PostgreSQL regression](../../tests/ut/postgres_metastore_test.cc) · [Cluster scenarios](../../tests/chaos/cluster_chaos.py)

To repeat one trial with PostgreSQL integration enabled, set `PG_BENCH_DIR` to a writable directory on the intended storage volume. Start each binary with a fresh database.

```sh
cmake --build build --target metaserver_group_bench
KYTE_TEST_PG_DATA_ROOT="$PG_BENCH_DIR" python3 tests/ut/with_postgres.py \
  python3 tests/ut/postgres_fixture.py build/metaserver_group_bench uaw8_3 8 192
```

<a id="postgres-group-transaction-counts"></a>

## Foreground transaction counts for a new group

On 2026-11-30 (UTC+8), `metaserver_group_bench` ran against a local, disk-backed PostgreSQL 15.19 primary using the Release build at `8887acc`. Each phase exercised a different operation on the same set of independent Blobs. The three layouts were Replica 3, EC_AW 8+3 and EC_UAW 8+3 with three redo units. Each unit had 64 MiB capacity and EC used 512 KiB stripes. The production MS service consumed fixture placement and CS receipts. Each trial verified the new mapping, adopted EOF, operation replay through the other MS and predecessor Seal tickets. [Benchmark driver](../../tests/benchmarks/metaserver_group_bench.cc)

| Healthy path | Placement read commands | Candidate write commands | Publication write commands | Total commands | Catalog transactions |
|---|---:|---:|---:|---:|---:|
| First group, starting at OpenWrite | 9 | 14 | 14 | 37 | 3 |
| Successor, starting at PrepareChunkGroup | 7 | 14 | 21 | 42 | 3 |

Each layout ran 32 operations per phase with a single caller and produced the same command counts. Counts come from complete, warmed connection checkouts in the PostgreSQL statement log. They include transaction control, authority and schema checks, and the pool's session reset. The separate CreateBlob and CreateSession operations, background ID refills and worker transactions fall outside the measured group phases. A healthy name lookup on the same build issued one guarded SELECT and one pool reset.

At 32 callers, 192 independent EC_UAW successor publications completed after 4,643 PostgreSQL serialization retries. The server log identified the namespace decision key in 4,629 locking-read failures. At eight callers it identified that key in 703 of 705 failures over 128 publications. These counts cover the MS catalog phase with generated CS receipts. They measure contention when writers cross group boundaries together. [Decision counter](../../src/metaserver/service.cc) · [Seal publication](../../src/metaserver/lifecycle.cc)

<a id="postgres-group-operations"></a>

## PostgreSQL Chunk Group preparation, publication and rotation

Measured on 2026-11-30 (UTC+8), using the production service at `02ffad2` and the new `metaserver_group_bench` driver. Two MS service instances used separate SQL pools against one local PostgreSQL 15.19 primary. The 32-vCPU Xeon Platinum 8582C VM used Clang 16, libc++, Release and a disk-backed ext4 virtio volume. PostgreSQL had 32 MiB shared buffers, 8 KiB blocks, fsync, full-page writes and synchronous commits. Each logical call owned a different Blob and writer. The fixture supplied RS placement and valid CS receipts for 64 MiB units, a full predecessor and a 512 KiB EC stripe. Network, encoding user bytes and physical CS Create were outside the measurement.

Each trial used a fresh database. Each MS warmed one writer per phase. The first phase also exercises connection pool expansion. Five layout/concurrency combinations ran three times in alternating order, for 11,520 timed API calls in total. Timings include complete retries of definite Busy replies with the same operation ID. Each trial verified mapping revisions, predecessor EOF, successor identity, replay and the exact number of Seal tickets and indexes. Tables show the median throughput and median trial p99. The run does not measure production cluster limits. [Per-trial samples](samples/metaserver/02ffad2-postgres-group-operations.csv)

| EC_UAW 8+3 phase | Healthy PG commands per call, one caller | 1 caller, calls/s · p99 ms | 8 callers, calls/s · p99 ms | 32 callers, calls/s · p99 ms |
|---|---:|---:|---:|---:|
| OpenWrite, prepare initial candidate | 28 | 178 · 13.4 | 725 · 139.9 | 104 · 1,848.3 |
| CommitChunkGroup, first publication | 14 | 268 · 7.8 | 2,074 · 16.9 | 3,995 · 22.5 |
| PrepareChunkGroup, private successor | 26 | 147 · 13.3 | 1,171 · 27.2 | 3,178 · 42.3 |
| CommitChunkGroup, seal predecessor and publish successor | 21 | 252 · 11.6 | 288 · 210.0 | 309 · 554.0 |
| LookupBlobId, live name | 6 | 582 · 4.0 | 3,883 · 4.4 | 17,981 · 2.5 |
| StatBlob, active tail | 7 | 626 · 4.5 | 4,543 · 4.1 | 18,836 · 2.4 |

Counts include transaction control, schema/authority checks and the connection reset. They exclude independent ID refills and failed attempts. Reads of a previously loaded group inside one transaction can reuse its decoded row. In a separate 32-caller trace, the 28 new PostgreSQL connections finished authentication 1.16–1.82 s after the first-open phase began. PostgreSQL logged no statement above 12 ms during that phase. Its cold-pool p99 includes connection establishment. Measure already-connected callers separately before changing placement.

| Layout, eight callers | Physical slots | Prepare successor, calls/s | Publish successor, calls/s | Publish p99 ms | Busy retries / publication |
|---|---:|---:|---:|---:|---:|
| Replica 3 | 3 | 1,121 | 434 | 170.2 | 3.80 |
| EC_AW 8+3 | 11 | 1,064 | 354 | 228.5 | 4.45 |
| EC_UAW 8+3 | 14 | 1,171 | 288 | 210.0 | 4.82 |

A separate diagnostic run matched server errors to the bound catalog key. At eight callers, 604 of 614 serialization failures during successor publication occurred on the locking read of the namespace decision counter. At 32 callers, 4,684 of 4,690 failures occurred on that same key across 192 successful rotations. Ordinary appends to an active group avoid this transaction. First publication has no predecessor to seal. A healthy rotation batches work, ready, and GC membership rows but also saves the predecessor before and during Seal. Preserve atomic publication of the new map and its predecessor decision in any optimization. [Group publication](../../src/metaserver/groups.cc) · [Decision counter](../../src/metaserver/service.cc) · [PostgreSQL transaction retries](https://www.postgresql.org/docs/15/mvcc-serialization-failure-handling.html)

Build with `KYTE_BUILD_BENCHMARKS=ON` and `KYTE_ENABLE_POSTGRES=ON`. Set `DISK_SCRATCH` to an existing writable disk directory. The fixture creates a private primary and a fresh test database. Valid layouts are `replica3`, `aw8_3` and `uaw8_3`.

```sh
cmake --build "$BUILD" --target metaserver_group_bench
KYTE_TEST_PG_DATA_ROOT="$DISK_SCRATCH" python3 tests/ut/with_postgres.py \
  python3 tests/ut/postgres_fixture.py "$BUILD/metaserver_group_bench" uaw8_3 32 192
```

<a id="postgres-create-rpc"></a>

## PostgreSQL CreateBlob through two MetaServers

Measured on 2026-11-29 (UTC+8). A shared public C++ SDK sent synchronous CreateBlob calls over loopback to two real MS processes discovered through RS. Each MS had four RPC workers and eight foreground SQL connections. The baseline was `19e94a1` (PG schema 13) and the candidate was `bc6e478` (PG schema 14). Both were Release builds with Clang 16.0.6 and libc++ on a 32-vCPU Xeon Platinum 8582C VM. A single PostgreSQL 15.19 primary used 128 MiB of shared buffers on an ext4 virtual disk, with fsync, full-page writes and synchronous commit enabled. The workload creates empty Blobs and needs no CS.

Five paired rounds alternated build order. Each arm started fresh services against an empty database, warmed both ID allocators and ran 768 requests per cell. Each call used a fresh operation ID. In the mixed and collision workloads, the specified fraction targeted one occupied name. After timing, the SDK looked up every name and checked the returned ID or the existing owner's ID. All 92,160 decisions and readbacks matched, including 33,760 expected rejections. The table shows medians of trial throughputs and trial-level nearest-rank p99. Startup, schema installation, seeding and readback are outside the timer. [Per-trial samples, p50 and rejection p99](samples/metaserver/bc6e478-postgres-create-rpc.csv)

| Occupied names | Callers | Calls/s, baseline → candidate | Throughput change | SDK p99 ms, baseline → candidate |
|---:|---:|---:|---:|---:|
| 0% | 1 | 316 → 770 | +143.6% | 5.95 → 1.97 |
| 0% | 8 | 5,691 → 8,529 | +49.9% | 3.01 → 2.03 |
| 0% | 32 | 6,396 → 10,662 | +66.7% | 19.89 → 17.39 |
| 0% | 64 | 6,258 → 9,696 | +54.9% | 37.50 → 35.34 |
| 10% | 1 | 344 → 696 | +102.6% | 5.82 → 5.06 |
| 10% | 8 | 5,569 → 6,244 | +12.1% | 3.02 → 2.89 |
| 10% | 32 | 6,424 → 8,723 | +35.8% | 19.62 → 16.45 |
| 10% | 64 | 6,381 → 8,199 | +28.5% | 35.63 → 37.54 |
| 100% | 1 | 339 → 232 | -31.6% | 5.61 → 7.23 |
| 100% | 8 | 5,550 → 3,200 | -42.3% | 2.85 → 5.40 |
| 100% | 32 | 6,452 → 3,625 | -43.8% | 22.62 → 26.54 |
| 100% | 64 | 6,481 → 3,684 | -43.2% | 39.65 → 44.79 |

The candidate completed more calls per second in all 20 paired fresh-name trials and all 20 mixed trials. At 32 callers with fresh names the gain was 66.7% and p99 fell by 2.50 ms. With about 10% occupied names and 64 callers, capacity rose 28.5% while p99 increased by 1.91 ms. With every name occupied, the cost of recording rejections reduced throughput by 31.6–43.8%. These measurements favor workloads dominated by new names. The crossover depends on collision frequency, concurrency and database latency.

A separate PostgreSQL statement trace captured nine warmed, successful creations across the two MS connections. Each baseline creation sent `BEGIN`, an authority/schema check, `SAVEPOINT`, separate receipt and name inserts, a two-row Blob/alias insert, a second authority/schema check, `COMMIT` and `DISCARD ALL`. The candidate sent one `CALL` per creation through connection return. DB-internal checks, the four index entries and the durable WAL commit still contribute to latency. The conflict workload pays for an unsuccessful optimistic call before the existing transaction records a durable rejection. Its throughput measures completed `AlreadyExists` responses. Cross-host network latency and synchronous standby replication were outside this experiment. [MS catalog contract](../publish/metaserver.md#sql-lock-boundaries) · [Native failure and command-count tests](../../tests/ut/postgres_metastore_test.cc)

An independent restart trial created 129 acknowledged Blobs on a separate PostgreSQL primary and recorded their SDK-visible IDs and all four types of catalog rows. The fixture terminated RS and both MS processes, stopped PostgreSQL in immediate mode and restarted it through WAL recovery. Fresh control processes and a new SDK returned the same 129 IDs. All 516 record keys and bodies matched byte for byte. This exercised database process recovery on the local disk.

Build `kytestore_rootserver` and `kytestore_metaserver` in two build directories and `metaserver_create_rpc_bench` in the candidate directory. Set `KYTE_TEST_PG_USER` and the optional host, port and password for a disposable test primary. The runner creates and removes each test database.

```sh
python3 tests/benchmarks/metaserver_create_postgres.py \
  --baseline build-baseline --candidate build-candidate --output create-rpc.csv
```

<a id="schema13-typed-id-ranges"></a>

## Typed ID ranges for Chunk Group placement

Measured on 2026-11-28 (UTC+8) with the schema-12 and schema-13 working trees based on `130b8763cbc2`. Two MS service instances had separate local caches and SQL pools and shared one MySQL Community 8.4.13 primary. The host had 32 Xeon Platinum 8582C vCPUs and an ext4 virtual disk. Both builds used Clang 16 and libc++ in Release mode. MySQL used a 128 MiB buffer pool, 16 KiB pages, flush-at-commit and a synchronous binlog. The schema-12 probe SHA-256 was `d74592ee9806b2e7929b164588eb19a9103b53180cc8cc3825a7d35c60492ea0`. The schema-13 probe SHA-256 was `f178d4314ab7e411d3813b395041b344f445cf09c03f30c0df163f1ed605d40f`.

The probe created each dataset in a fresh database. Callers were divided between the two MS instances. Group creation used 64 MiB units, a real catalog and fixture RS placement and CS receipts. Each trial warmed two complete Blobs before measuring four stages. The three rounds covered EC_UAW 8+3 with 1, 8 and 32 callers (48, 128 and 192 Blobs per stage) and three replicas with eight callers (80 Blobs). Execution order was baseline first in rounds one and three, reversed in round two. The probe checked group bindings, maps, seal tickets, GC ownership and replay after each run. Each arm completed 5,376 timed calls. The baseline recorded 0 operation retries and the typed allocator recorded 0. [All 96 samples](samples/metaserver/130b876-schema13-typed-ids.csv) · [Earlier publication benchmark](#group-publication-landed)

Operation labels use the current MS names. The benchmark binaries used the earlier spellings `PrepareChunk` and `CommitChunk`. Values are medians of three trial-level throughputs and p99s. Each cell shows schema 12 → schema 13.

| Layout | Callers | Operation | Calls/s | p99 ms |
|---|---:|---|---:|---:|
| EC_UAW 8+3 | 1 | OpenWrite, first group | 94.7 → 88.5 | 29.5 → 24.5 |
| EC_UAW 8+3 | 1 | PrepareChunkGroup, next group | 113.0 → 109.2 | 19.3 → 17.8 |
| EC_UAW 8+3 | 1 | CommitChunkGroup, next group and predecessor Seal | 95.0 → 118.5 | 20.1 → 15.7 |
| EC_UAW 8+3 | 8 | OpenWrite, first group | 170.9 → 765.3 | 67.6 → 29.5 |
| EC_UAW 8+3 | 8 | CommitChunkGroup, first group | 1,075.8 → 1,109.9 | 13.1 → 11.0 |
| EC_UAW 8+3 | 8 | PrepareChunkGroup, next group | 190.1 → 1,053.4 | 54.2 → 13.6 |
| EC_UAW 8+3 | 8 | CommitChunkGroup, next group and predecessor Seal | 130.0 → 126.1 | 76.3 → 80.2 |
| EC_UAW 8+3 | 32 | OpenWrite, first group | 186.9 → 1,989.9 | 216.7 → 43.8 |
| EC_UAW 8+3 | 32 | CommitChunkGroup, first group | 3,457.7 → 3,465.5 | 10.1 → 16.6 |
| EC_UAW 8+3 | 32 | PrepareChunkGroup, next group | 180.8 → 3,026.4 | 191.6 → 12.7 |
| EC_UAW 8+3 | 32 | CommitChunkGroup, next group and predecessor Seal | 121.5 → 131.2 | 281.4 → 259.8 |
| Replica 3 | 8 | OpenWrite, first group | 198.4 → 868.3 | 50.0 → 17.4 |
| Replica 3 | 8 | PrepareChunkGroup, next group | 213.8 → 1,106.4 | 50.0 → 16.2 |
| Replica 3 | 8 | CommitChunkGroup, next group and predecessor Seal | 156.5 → 159.7 | 73.2 → 73.9 |

At 32 callers, successor preparation recorded 0.99 → 0.00 InnoDB row-lock waits and 5.0 → 4.0 write statements per call. The probe's CSV column `inserts` counts all write statements. With a committed local span, the placement transaction can insert the new group without updating a shared Chunk counter. Successor publication still recorded 0.99 → 0.99 row-lock waits per call. It writes the predecessor's decision revision, tickets and map change in one transaction. The aggregate counters do not time the revision lock separately. These measurements cover warm control-plane allocation on one database host. [Allocation contract](../publish/metaserver.md#namespace-id-reservations) · [Seal transaction](../../src/metaserver/lifecycle.cc)

<a id="schema12-mapping-buffer-pool"></a>

## InnoDB buffer pool and SDK metadata reads

Measured on 2026-11-28, 22:01–22:05 UTC+8, on a 32-vCPU Xeon Platinum 8582C VM with an ext4 virtual disk. The Clang 16.0.6/libc++ Release probe used the schema-12 working tree based on `130b8763cbc2`, binary SHA-256 `92b710c165605ea9a49c6854d35f76ff0550bb112e1adb98da86df8f60d6a031`. The SDK metadata client sent loopback RPCs to a running MS with four control workers, a 16-connection foreground SQL pool, and live RS discovery. A separate series called the MS service directly. Each run started a private MySQL Community 8.4.13 primary, used one buffer pool instance, 16 KiB pages, a 100 MiB redo capacity, flush-at-commit and a synchronous binlog. [Probe and read-back checks](../../tests/experiments/metaserver_mapping_probe.cc) · [All 162 timed samples](samples/metaserver/130b876-schema12-readmap-buffer-pool.csv)

Each database held 32 Blobs with 256 sealed EC_UAW 8+3 groups per Blob, 64 MiB units and 128 GiB of mapped user address space per Blob. The fixture materialized metadata and exercised only the control plane. The probe seeded 131,104 catalog rows. InnoDB reported 55,230,464 bytes of clustered index for `ms_records` after `ANALYZE TABLE`. The workload requested a random single group, eight adjacent groups, or the complete map of a random Blob. It verified returned boundaries, identities and placement, including all 256 groups for a full open. Each process warmed up with 32 SDK calls per scenario. Fresh instances ran sequentially with buffer pools of 128, 32, 512, 512, 32 and 128 MiB. The probe rotated scenarios over three rounds per instance, with 256 calls per timed series. All 27,648 RPCs and 13,824 direct service calls passed.

The table shows eight concurrent SDK callers. Throughput and p99 are medians of six round-level values per cell. Page reads are the sum of the `Innodb_buffer_pool_reads` deltas divided by the 1,536 completed RPCs for that cell. These counters measure InnoDB page fetches. The OS and device can also cache reads.

| Metadata operation | Buffer pool | RPC/s | RPC p99 (ms) | InnoDB page reads/RPC |
|---|---:|---:|---:|---:|
| Get one group | 32 MiB | 3,101 | 4.64 | 0.69 |
| Get one group | 128 MiB | 4,105 | 3.56 | 0 |
| Get one group | 512 MiB | 4,273 | 2.87 | 0 |
| Get eight groups | 32 MiB | 1,978 | 6.92 | 1.68 |
| Get eight groups | 128 MiB | 3,139 | 4.27 | 0 |
| Get eight groups | 512 MiB | 3,216 | 3.59 | 0 |
| Open a 256-group Blob | 32 MiB | 217 | 67.76 | 21.88 |
| Open a 256-group Blob | 128 MiB | 280 | 35.69 | 0 |
| Open a 256-group Blob | 512 MiB | 275 | 36.20 | 0 |

The 32 MiB instances recorded 132,362 page fetches across all timed paths. Both larger sizes served all timed reads with zero page fetches. With one SDK caller the full open had median p50 of 7.56 ms at 128 MiB and 7.43 ms at 512 MiB. Every canonical group body was 4,848 bytes. Opening a complete Blob fetched 1,241,088 bytes of group bodies from MySQL and returned 73,226 bytes of SDK response body. This measures the working set and bytes on the two links. Attributing the remaining latency to SQL, decoding, validation, worker queueing or RPC requires separate timing. Production cache sizing also needs the deployed catalog, write mix and background traffic. [Read-map assembly](../../src/metaserver/read_map.cc) · [Tuning and follow-up experiments](../discussion/metaserver-mysql-scale-review.md#sizing-mysql-for-the-workload)

To repeat a series, start a private MySQL with the selected `innodb_buffer_pool_size`, `innodb_buffer_pool_chunk_size=1M`, `innodb_buffer_pool_instances=1`, and buffer pool dump and load disabled. Build the `kyte_metaserver_mapping_probe` Release target with MySQL, Photon and experiments enabled. Set `KYTE_TEST_MYSQL_HOST`, `KYTE_TEST_MYSQL_PORT`, `KYTE_TEST_MYSQL_USER` and `KYTE_TEST_MYSQL_PASSWORD` for that instance. The fixture creates and removes a scratch database for each invocation.

```sh
KYTE_MYSQL_POOL_SIZE=16 python3 tests/ut/mysql_fixture.py build/kyte_metaserver_mapping_probe --calls-per-scenario 256
```

<a id="group-catalog-engines"></a>

## MySQL, PostgreSQL and FoundationDB catalog transactions

Measured on 2026-11-28 (UTC+8) on one 32-vCPU Xeon Platinum 8582C VM, using the same ext4 virtual disk and TCP loopback. The test ran MySQL Community 8.4.13, PostgreSQL 15.19 and FoundationDB 7.1.38 as real database processes. MySQL used InnoDB, a 128 MiB buffer pool, flush-at-commit and a synchronous binary log. PostgreSQL used 128 MiB shared buffers, fsync, full-page writes and synchronous commit. FoundationDB used one process, one coordinator, single redundancy, the SSD storage engine, a 128 MiB cache and a 5 GiB process memory limit. FDB reported healthy storage before and after the measured runs. Each write was acknowledged by its local database. The trials used one machine and one durable copy. [Portable experiment](../../tests/experiments/metastore_group_backends.py) · [Per-trial samples](samples/metaserver/130b876-schema12-catalog-engines.csv)

The substrate probe models schema-12 operations with identical logical keys, record bytes, ordering and acknowledgement boundaries. Each writer has a distinct Blob. Create uses a locally allocated ID, claims the eight-byte name and operation key, and inserts the Blob and alias. Prepare reserves a group ID and 14 physical IDs, stores the 4,800-byte group and 14 reverse mappings, and updates the Blob and receipt. Publish checks the predecessor and candidate, records progress and the mapping, and persists 14 Seal tickets with their 28 secondary keys. The read gets the Blob, seeks the sealed mapping and fetches its group. The measured dataset has one mapping per Blob and fits in memory. The probe models the catalog after placement. It omits MS validation, codec checksums, schema authority checks, CS/RS RPCs and physical Chunk I/O. SQL uses MySQLdb and psycopg2 with multi-row inserts and serializable sessions. FDB uses its native client through the Python binding, issues immutable-key existence reads as a batch, and commits the buffered writes. Connection setup and seeding are outside the timed interval.

Three rounds rotated engine order at each caller count. Each cell reports the median of three 256-operation samples per phase. Requests use independent persistent SQL connections or independent FDB transactions on the shared network client. Each trial replays a receipt for every mutation phase and verifies all Blob records, name bindings, sequence reservations, groups, reverse mappings, task indexes and receipts before being counted. [PostgreSQL isolation](https://www.postgresql.org/docs/15/transaction-iso.html) · [FoundationDB transactions and conflict ranges](https://apple.github.io/foundationdb/developer-guide.html)

| Callers | Catalog operation | MySQL ops/s | PostgreSQL ops/s | FDB ops/s | MySQL p99 ms | PostgreSQL p99 ms | FDB p99 ms |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | Create an empty Blob | 229 | 621 | 260 | 8.2 | 3.8 | 5.9 |
| 1 | Prepare a successor | 138 | 323 | 183 | 10.3 | 6.3 | 8.1 |
| 1 | Publish and enqueue Seal work | 146 | 180 | 134 | 12.1 | 10.2 | 11.1 |
| 1 | Read one sealed mapping and group | 4,411 | 2,901 | 832 | 0.8 | 2.5 | 3.4 |
| 8 | Create an empty Blob | 1,184 | 2,936 | 1,244 | 13.0 | 7.3 | 14.4 |
| 8 | Prepare a successor | 180 | 290 | 173 | 61.6 | 564.8 | 841.9 |
| 8 | Publish and enqueue Seal work | 129 | 174 | 112 | 72.4 | 850.7 | 1156.3 |
| 8 | Read one sealed mapping and group | 4,518 | 6,108 | 1,454 | 4.1 | 5.4 | 14.9 |
| 32 | Create an empty Blob | 2,394 | 3,493 | 778 | 22.6 | 22.6 | 63.1 |
| 32 | Prepare a successor | 178 | 252 | 63 | 199.3 | 882.9 | 3528.5 |
| 32 | Publish and enqueue Seal work | 134 | 145 | 12 | 260.3 | 1357.6 | 16455.7 |
| 32 | Read one sealed mapping and group | 3,662 | 3,118 | 942 | 19.8 | 26.3 | 47.7 |

### Isolating the shared counters

The production layout uses a single high-water mark per namespace for each of Chunk IDs, decisions and tickets. The following diagnostic assigned each Blob to one of 16 disjoint in-memory-selected ID ranges and repeated the same transactions at 32 callers. All keys and payload widths are otherwise unchanged. These ranges exist only in the test. The retries below sum three rounds (768 successful requests per phase); throughput and p99 are per-trial medians. [Counter sensitivity samples](samples/metaserver/130b876-schema12-catalog-engine-counters.csv)

| Engine | Operation | One counter ops/s | 16 lanes ops/s | One counter p99 ms | 16 lanes p99 ms | One counter retries | 16 lanes retries |
|---|---|---:|---:|---:|---:|---:|---:|
| MySQL | Prepare a successor | 178 | 950 | 199.3 | 67.4 | 0 | 0 |
| MySQL | Publish and enqueue Seal work | 134 | 580 | 260.3 | 121.8 | 0 | 0 |
| PostgreSQL | Prepare a successor | 252 | 526 | 882.9 | 315.7 | 1,490 | 1,097 |
| PostgreSQL | Publish and enqueue Seal work | 145 | 270 | 1357.6 | 784.9 | 1,763 | 1,744 |
| FoundationDB | Prepare a successor | 63 | 142 | 3528.5 | 1134.1 | 3,605 | 894 |
| FoundationDB | Publish and enqueue Seal work | 12 | 59 | 16455.7 | 2701.4 | 8,509 | 990 |

A preliminary 32-caller PostgreSQL trial exhausted a 100-attempt budget with jitter capped at 25 ms. Its incomplete trial is excluded from the tables. All engines retried only confirmed serialization conflicts, deadlocks or rolled-back lock waits, with exponential jitter capped at 200 ms and a 60-second per-operation budget. Ambiguous commit results fail the experiment. All final trials completed with exact catalog contents. Rates include caller backoff. FDB's transaction reset leaves retry delays to the same policy as SQL. The SQL clients transport binary parameters differently and the Python scheduler contributes to the high-concurrency numbers.

For the current service, keep MySQL as the default. PostgreSQL is the strongest candidate for a second adapter when independent Blob creation dominates. At eight callers its creation rate was 2,936/s versus MySQL's 1,184/s. With 32 callers on the shared counters PostgreSQL published 145 successors/s and MySQL 134/s, with p99 of 1,358 and 260 ms. At this concurrency InnoDB queued writers on the hot records. PostgreSQL and FDB encountered serializable conflicts and shared the client retry policy. FDB needed 8,509 retries across 768 successfully published successors. FDB's optimistic conflict checking means adding servers alone does not remove contention on a key updated in every transaction. The 16-lane diagnostic increased publish throughput from 134 to 580/s for MySQL, 145 to 270/s for PostgreSQL, and 12 to 59/s for FDB. The shared counters are a higher-priority scaling experiment than replacing the default database on the strength of single-host throughput. [InnoDB locking](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html) · [PostgreSQL serialization](https://www.postgresql.org/docs/15/transaction-iso.html) · [FDB transaction conflicts](https://apple.github.io/foundationdb/developer-guide.html)

A replicated deployment with disjoint ownership ranges, production clients, a larger-than-memory catalog and a realistic create/read/rotation mix would be a separate comparison. The timed probe's SHA-256 was `77df56369e41412408b373eca55793fb683bdb236c0394c0a12fb6305b8aa7b4`. The checked-in probe also requires a successful namespace reservation before teardown can delete its keys. The production service currently supplies a MySQL adapter. [Backend selection](../../src/metastore/options.cc)

To reproduce, use dedicated test databases on the same device and the Python MySQLdb, psycopg2 and matching FoundationDB client bindings. Set the MySQL database variables, PostgreSQL DSN and FDB cluster-file path listed by the probe's help. Both SQL accounts need permission to create a table. The probe deletes only its randomly generated namespace after validation.

```sh
python3 tests/experiments/metastore_group_backends.py --groups 256 --rounds 3 --callers 1 8 32
python3 tests/experiments/metastore_group_backends.py --groups 256 --rounds 3 --callers 32 --counter-lanes 16
```

<a id="group-publication-landed"></a>

## Production group allocation, publication and operation claims

Measured on 2026-11-28 (UTC+8), working tree based on `130b8763cbc2`, MS schema 12. Two MS service instances used separate pools on one private MySQL Community 8.4.13 primary, loopback TCP, 128 MiB InnoDB buffer pool, 16 KiB pages, flush-at-commit and synchronous binary logging. The host had 32 Xeon Platinum 8582C vCPUs and an ext4 virtual block device. The probe called the C++ service directly with fake RS placement and CS receipts. Each operation included its durable commit and any caller retries. Three trials alternated baseline and production order. Cases used 48 distinct Blobs at one caller and 128 at eight UAW callers, or 80 for the eight-caller control layouts. Values are medians of the three per-trial throughput and p99 measurements. [Phase definitions and fixture checks](#chunk-group-publication) · [All paired observations](samples/metaserver/130b876-schema12-group-production.csv)

| EC_UAW 8+3, eight callers | Baseline calls/s | Production calls/s | Baseline p99 ms | Production p99 ms | Writes per successful attempt, before → after |
|---|---:|---:|---:|---:|---:|
| OpenWrite, first candidate | 109.2 | 170.4 | 267.0 | 58.2 | 33 → 6 |
| CommitChunk, first publication | 349.4 | 1,029.6 | 46.8 | 14.4 | 3 → 4 |
| PrepareChunk, successor | 108.9 | 190.1 | 87.3 | 55.1 | 32 → 5 |
| CommitChunk, successor and predecessor Seal | 77.9 | 126.2 | 119.7 | 75.8 | 63 → 10 |

During the three eight-caller UAW trials, opening and first publication retried 1,609 and 83 times in the baseline, respectively. The final service completed all 4,032 timed calls across the layouts and concurrency levels without a retry. One namespace-level Chunk sequence and the decision and task sequences still serialize competing transactions. A hot row can cause queues without aborts. The baseline probe recognized a legacy `IO_ERROR` only when the connection confirmed deadlock 1213. The production probe accepted the retryable service status directly. The final client counted write statement executions; successful serial attempts give the per-attempt counts in the table. The baseline probe SHA-256 was `3bf28783a63b71066540654cfb727936cf91c02aa0817f7e7b6caf5c0b711bb8` and the production probe SHA-256 was `d0eb69932eab19859a19eff21c25eca42857f8d652e2d82e641a23d645799ac0`.

At one UAW caller the first Commit went from 140.4 to 102.5 calls/s and p99 from 19.6 to 25.6 ms. The production path performs an extra unique-key receipt claim on this phase. Host scheduling and database commit latency also varied across the trials. At eight Replica3 callers first OpenWrite was also slower (223.6 → 212.4 calls/s) while its p99 fell from 132.0 to 56.9 ms. Successor Prepare/Commit increased from 205.9/128.6 to 207.4/142.1 calls/s for Replica3, and from 130.7/88.5 to 193.1/139.3 for EC_AW 8+3.

### Final replay and rollback verification

A second three-round paired series ran on the revision that reclaims an undone operation key before recording a business rejection. The MySQL test interleaved a second connection's receipt claim at the actual rollback-to-savepoint boundary. It verified that exactly one argument digest remained authoritative. The same suite exercised a real InnoDB deadlock during a locking range query, ID and ticket exhaustion, fresh-key collision, cross-MS replay, a lost COMMIT reply and daemon restart. [Regression cases](../../tests/ut/mysql_ms_test.cc) · [Per-trial samples](samples/metaserver/130b876-schema12-group-verified.csv)

| EC_UAW 8+3 | Callers | Baseline calls/s | Final calls/s | Baseline p99 ms | Final p99 ms |
|---|---:|---:|---:|---:|---:|
| First OpenWrite | 1 | 70.9 | 96.0 | 35.5 | 23.4 |
| First Commit | 1 | 117.0 | 99.8 | 22.9 | 24.2 |
| Successor Prepare | 1 | 74.0 | 103.2 | 33.0 | 23.0 |
| Successor Commit | 1 | 84.5 | 99.3 | 23.7 | 22.2 |
| First OpenWrite | 8 | 104.2 | 166.1 | 343.1 | 73.3 |
| First Commit | 8 | 313.8 | 970.6 | 67.8 | 15.8 |
| Successor Prepare | 8 | 112.8 | 187.2 | 94.7 | 55.6 |
| Successor Commit | 8 | 71.8 | 121.1 | 137.1 | 79.1 |

The final binary completed 4,032 timed service calls with 0 retries. Its instrumented probe SHA-256 was `d74592ee9806b2e7929b164588eb19a9103b53180cc8cc3825a7d35c60492ea0`. Each trial validated the mappings, Seal tickets and operation replays after timing. The final Clang 16/libc++ build passed all 72 unit-suite cases, including the real-process Blob cluster. MS chaos passed seeds 28971–28974 with 60 scenarios per seed and a 75,000 per million fault rate at each enabled site. All 15 configured fault sites fired. The repair-route oracle checks each eligible, durable donor even when another disk is already isolated. [MS chaos](../../tests/chaos/metaserver_chaos.cc)

<a id="chunk-group-publication"></a>

## Schema 12 · Preparing and publishing Chunk Groups

On 2026-11-28 (UTC+8), two MS service instances with separate connection pools shared a private MySQL 8.4.13 primary over loopback. The 32-vCPU Xeon Platinum 8582C VM used an ext4 virtual disk, a 128 MiB InnoDB buffer pool, 16 KiB pages, flush-at-commit and a synchronous binary log. Clang 16/libc++ Release built the schema-12 working tree based on `130b8763cbc2` and three experimental variants. All four used the same tables and transaction isolation. [MS group lifecycle](../../src/metaserver/groups.cc) · [SDK physical creation and activation](../../src/sdk/blob_io.cc)

Each writer started with a distinct 2 GiB Blob and a live session. `open_first` timed OpenWrite through persistence of the private first candidate. `publish_first` timed its CommitChunk with fixture CS creation receipts. `prepare_next` timed PrepareChunk with an active predecessor. `publish_next` timed CommitChunk with a healthy full predecessor, including durable per-slot Seal work. Physical Chunks were 64 MiB. The 8+3 layouts used 512 KiB stripes and adopted a 512 MiB predecessor. Replica3 adopted 64 MiB. RS and CS test doubles supplied the topology, creation receipts and old-group progress. MySQL committed to disk. The service latency includes any same-operation retries. Each phase ran separately.

| Variant | Transaction change |
|---|---|
| `current` | Working-tree service and store. |
| `group` | Advance the namespace Chunk sequence once by the exact number of new IDs. Insert all new physical-ID mappings and the private group together in the same transaction. |
| `group_seal` | Also reserve the healthy predecessor's Seal ticket IDs together and insert the work, ready and GC membership rows for all slots in one statement. Each ticket retains its slot, target UID, revision and seal length. |
| `full` | Also skip the reverse mapping lookup when the locked Blob row proves this is the first group. Published, truncated and previously used Blobs retain the predecessor check. |

The following counts cover write statement executions for one successful attempt. The serial UAW measurements confirmed the counts through the MySQL client. Fresh EC physical IDs and their reverse mappings still have one entry per slot. Replica slots share their physical ID. The first OpenWrite performs one extra write for the session-to-Blob binding compared with PrepareChunk. [Group allocation](../../src/metaserver/groups.cc) · [Seal decision](../../src/metaserver/lifecycle.cc) · [Work registration](../../src/metaserver/maintenance.cc)

| Layout | Prepare successor, current → full | Commit first group, current → full | Commit successor and seal full predecessor, current → full |
|---|---:|---:|---:|
| Replica3 | 5 → 4 | 3 → 3 | 19 → 9 |
| EC_AW 8+3 | 26 → 4 | 3 → 3 | 51 → 9 |
| EC_UAW 8+3 | 32 → 4 | 3 → 3 | 63 → 9 |

The four rounds used different variant orders and a fresh database for each of the 48 trials. Two complete group transitions warmed each database. The timed phases ran on 64 distinct writers at one caller and 128 at eight callers for UAW, or 96 at eight callers for Replica and AW. All 18,432 phase calls completed. The table gives the median of four throughputs and the median of four per-trial p99s for EC_UAW 8+3 at eight callers. The CSV includes all layouts, concurrency levels and intermediate variants. Its `inserts` column counts write statement executions, including attempts that subsequently rolled back. [Per-trial samples](samples/metaserver/130b876-schema12-group-publication.csv)

| MS phase | Current, calls/s | Combined prototype, calls/s | Current p99, ms | Combined p99, ms |
|---|---:|---:|---:|---:|
| OpenWrite, first candidate | 113.4 | 189.3 | 272.7 | 95.4 |
| CommitChunk, first publication | 388.3 | 1,116.0 | 48.9 | 15.9 |
| PrepareChunk, successor | 124.6 | 194.6 | 90.1 | 55.1 |
| CommitChunk, successor and predecessor Seal work | 81.1 | 135.9 | 128.4 | 74.4 |

Batching only group allocation raised successor Prepare throughput to 189.7 calls/s, while its Commit remained at 81.8. Batching Seal work raised that Commit to 128.8 calls/s. Skipping the first group's empty history lookup reduced first-publication p99 from 53.3 ms in the group-and-Seal variant to 15.9 ms. In the combined variant the two successor phases still each recorded 127 InnoDB row waits per 128 calls. At one caller their UAW throughputs moved from 102.0 to 116.0 and from 87.4 to 109.7 calls/s, respectively. Serial Prepare p99 moved from 21.4 to 23.5 ms.

At eight callers, EC_AW 8+3 successor Prepare and Commit increased from 131.5 to 213.5 and from 92.3 to 150.3 calls/s. Replica3 successor Prepare moved from 209.3 to 214.9 and Commit from 137.9 to 148.6. Replica3 OpenWrite throughput fell from 226.0 to 215.3 calls/s, while its p99 fell from 163.6 to 90.3 ms. The smaller change in successor Prepare is consistent with the single physical-ID mapping shared by Replica slots.

The burst of independent first writers exposed a metastore error-classification issue. Across 512 baseline UAW OpenWrite calls at eight callers, the probe retried 2,507 times. In 1,301 of those attempts, fetching the empty reverse mapping returned statement errno zero while the connection reported deadlock 1213 (SQLSTATE 40001). The service returned `IO_ERROR` with “MySQL 0”. The probe retried this case only after observing connection errno 1213 on that failed call. Normal retryable statuses used the same operation ID and short jittered backoff. The combined variant needed 647 retries for 512 OpenWrite calls, all with an ordinary retryable status. InnoDB rolls back the complete deadlock victim transaction. A lost commit acknowledgement still requires operation resolution. [MySQL client result handling](../../src/metastore/mysql/session.cc) · [InnoDB error handling](https://dev.mysql.com/doc/refman/8.4/en/innodb-error-handling.html)

Two additional eight-caller runs captured InnoDB's last deadlock outside the timing trials. In the baseline, a reverse lookup on the Mapping prefix and an insert of another Blob's operation receipt waited on each other. In the combined prototype, two distinct receipts each held a primary-index gap lock and requested an insert-intention lock in the same gap. This gives a separate target for the remaining retries. The catalog's CreateBlob already claims a new receipt with a conditional insert. Applying that approach to group changes needs to preserve pending decisions, argument checks and replay across MS instances. [Generic mutation handling](../../src/metaserver/service.cc) · [CreateBlob receipt claim](../../src/metaserver/catalog.cc)

After every trial the probe checked the physical-to-group mappings, all bound UIDs, the adopted readable boundary, the current and sealed groups, and the Work, Ready and GC membership entries for every old-group slot. It replayed Prepare and Commit using their original operation IDs. The combined prototype also passed the in-memory MS service contract and the managed MySQL suite, including a lost Commit reply, transaction rollback and recovery after a daemon crash. Baseline probe SHA-256 was `3bf28783a63b71066540654cfb727936cf91c02aa0817f7e7b6caf5c0b711bb8`. Combined probe SHA-256 was `2dc6a6471f2b55cc935411194e6c6e73b5f58ed6209b92e032cb0c6f3b43b4c3`. [MySQL failure tests](../../tests/ut/run_mysql_ms.py)

<a id="schema12-blob-id-ranges"></a>

## Schema 12 · Demand-driven Blob ID ranges

Measured on 2026-11-28 (UTC+8) on the same 32-vCPU Xeon Platinum 8582C VM, ext4 virtual disk and private MySQL Community 8.4.13 primary over loopback. Both Clang 16/libc++ Release binaries use working trees based on `130b8763cbc2`. Schema 11 already included the counter-first lock optimization. Schema 12 reserved ranges per MS and claimed the receipt and name by unique key. The primary used a 128 MiB buffer pool, 16 KiB InnoDB pages, flush-at-commit and synchronous binary log. Fault injection was compiled in and disabled. The fixture runs two service instances with separate connection pools, uses the production catalog and verifies every returned ID against a name lookup. It measures time through durable commit. SDK/RS network latency and CS I/O are outside the timed call.

Each cell spans two trials in fresh databases with reversed build order. The single-caller runs created 512 distinct names and the concurrent runs created 1,024. The benchmark seeds one Blob on the first MS before timing. Starting the second instance's first range and checking cold receipts are included. InnoDB waits cover all active keys in the private server. [Paired samples](samples/metaserver/130b876-schema12-blob-id-ranges.csv)

| Callers | Schema 11 creates/s | Schema 12 creates/s | Schema 11 p99, ms | Schema 12 p99, ms | Schema 11 row waits | Schema 12 row waits |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 190–219 | 155–189 | 9.9–10.7 | 10.5–10.6 | 0 | 0 |
| 8 | 213–216 | 1,533–1,605 | 50.8–51.3 | 12.3–13.0 | 1,023 | 0 |
| 32 | 206–213 | 4,726–4,781 | 173.4–184.4 | 22.0–23.1 | 1,023 | 5–7 |
| 64 | 211–213 | 7,093–7,631 | 337.1–355.7 | 19.0–27.1 | 1,023 | 8 |

Every successful Create still needed its own durable catalog decision. The default pair reserved 2,000,000 IDs across both instances in each concurrent trial. Both builds completed the distinct-name runs with zero deadlocks. In the 32-caller mixed control workload (50% OpenRead, 25% Create, 25% work), Create p99 went from 67.5–86.9 to 19.1–31.0 ms. Read and work samples are included in the paired CSV.

Longer paired runs used 2,048 serial creates and 4,096 mixed operations. Serial throughput was 180–197 creates/s on schema 11 and 207–245 on schema 12, reversing the ordering of the short serial runs. These measurements show a repeatable gain for concurrent distinct names. They do not establish a consistent gain for a single caller. In the longer mixed runs, total throughput was 786–811 versus 778–785 operations/s. Create p99 was 59.9–68.5 versus 10.1 ms. [Longer serial and mixed samples](samples/metaserver/130b876-schema12-blob-id-steady.csv)

The full Clang/libc++ unit suite passed 72 cases, including the multi-process Blob cluster. On real MySQL the second MS completed a distinct-name Create while the first held its catalog commit. The migration imported a high-water mark near `UINT64_MAX` in a namespace with no remaining Blob rows. The lost-reply probe discarded an unconfirmed reservation, then verified the higher committed range after a daemon crash. Four MS chaos seeds (20801–20804) ran 60 trials each with 5% fault injection, including 11 failures before reservation commit and seven lost reservation acknowledgements. [Allocator contract tests](../../tests/ut/id_allocator_test.cc) · [MySQL fault tests](../../tests/ut/run_mysql_ms.py)

### Range handoff

Two further 32-caller runs per setting created 8,192 distinct names each. The batch sizes of 64 are stress configurations. The first-ID samples time the entire Create receiving the first ID of a range. The single default sample per trial is the cold start on the second MS. A zero watermark signals when the last ID is consumed. [Handoff samples](samples/metaserver/130b876-schema12-blob-id-handoff.csv)

| Batch / watermark | Creates/s | All Create p99, ms | Timed range starts per trial | First-ID p99, ms |
|---|---:|---:|---:|---:|
| 1,000,000 / 100,000 | 5,362–5,585 | 13.7–13.8 | 1 | 13.7–47.4 |
| 64 / 16 | 5,516–5,522 | 11.2–12.4 | 128 | 12.6–14.4 |
| 64 / 0 | 5,338–5,404 | 13.3 | 128 | 17.5–29.7 |

Use a dedicated test MySQL instance with the environment described in the [test guide](../../tests/README.md). The public benchmark accepts `--blob-id-range 64 16` to repeat the handoff case.

```sh
build/metaserver_bench --build-dir build --workload create --threads 32 --iterations 8192 \
  --warmup 0 --trials 2 --blob-id-range 64 16 --output /tmp/kyte-ms-range-handoff
```

Benchmark SHA-256 for schema 11 was `b1847f5904e99d5ef102a9255a80986afecfdeca0eded7468354005beada0bf1` and for schema 12 was `483e13829c4c2284dd678989b98d5514f2d65ed38c95efb53689994e8a0f18ed`. [Allocator contract](../publish/metaserver.md#namespace-id-reservations)

### CreateBlob statement costs with locally reserved IDs

On 2026-11-28 (UTC+8), the schema-12 binary above ran two trials each at one and 64 callers against a private MySQL 8.4.13 primary on the same VM and virtual disk. Each trial used fresh tables, distinct names and the default range size. The order was 1, 64, 64, 1. Performance Schema retained 55,000 statement events in `events_statements_history_long`. Each measured Create had three write executions affecting one receipt, one name, and two rows for the Blob and its reverse name. All 2,816 timed Creates matched this sequence and resolved to the expected ID. The bootstrap Create, cold receipt lookups, range reservations and post-run verification were excluded from the statement averages. [Catalog transaction](../../src/metaserver/catalog.cc) · [Per-trial samples](samples/metaserver/130b876-schema12-create-stages.csv)

| Callers | Creates per trial | Mean MySQL session span, ms | Three write executions, ms | SQL COMMIT, ms | Writes + COMMIT as share of span | Row lock waits per trial |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 384 | 4.99–5.03 | 0.26–0.28 | 2.14–2.24 | 48–50% | 0 |
| 64 | 1,024 | 8.41–9.55 | 2.87–3.21 | 4.25–4.38 | 78–86% | 6 |

The session span runs from the start of the pooled connection's `SET SESSION` through the end of its reset, measured separately for each successful transaction. The write column sums the three server-side `Execute` events. Statement preparation, closing statements, two primary and schema checks, `BEGIN`, `SAVEPOINT` and elapsed time between commands account for the rest. Including preparation and statement close brings the three writes to 0.40–0.43 ms at one caller and 3.04–3.38 ms at 64. COMMIT time includes MySQL processing and durable-log waits. Attributing storage flush time and InnoDB latch waits individually requires lower-level tracing. The service benchmark measures its own p99 across the whole call, including time outside the SQL session. [Measurement boundaries](../../tests/benchmarks/metaserver_mysql_bench.cc) · [MySQL transaction](../../src/metaserver/sql/store.cc)

<a id="create-blob-catalog-tables"></a>

### CreateBlob with one or three catalog tables

On 2026-11-28 (UTC+8), three experimental builds based on `130b8763cbc2` used the production CreateBlob service and MySQL transaction code on the same 32-vCPU VM, ext4 virtual disk and loopback MySQL 8.4.13 primary. Clang 16/libc++ built the Release binaries. InnoDB used a 128 MiB buffer pool, 16 KiB pages, `innodb_flush_log_at_trx_commit=1`, binary logging and `sync_binlog=1`. All builds took IDs from the same demand-driven allocator and used three sequential catalog write statements and one durable commit for a successful new name. [Service workload](../../tests/benchmarks/metaserver_mysql_bench.cc) · [Per-trial results](samples/metaserver/130b876-schema12-create-layouts.csv)

| Layout | What the transaction wrote | Creates/s, 1 caller | p99 ms, 1 caller | Creates/s, 64 callers | p99 ms, 64 callers |
|---|---|---:|---:|---:|---:|
| Shared | Receipt, name, and a two-row Blob/alias insert into `ms_records` | 221 | 9.31 | 8,768 | 21.40 |
| Three tables, original keys | Receipt and name each had their own table. Blob and alias shared the third table, preserving the two-row insert and the encoded keys and bodies | 191 | 9.72 | 8,823 | 20.68 |
| Three tables, indexed names | Receipt, name and Blob each had their own table and typed primary key. A secondary index served reverse-name lookups | 203 | 10.05 | 8,781 | 22.10 |

The indexed build keyed receipts by `(namespace_id, scope_id, op_high, op_low)`, names by `(namespace_id, name VARBINARY(1024))`, and Blobs by `(namespace_id, blob_id)`. Its name row carried the Blob ID and checksummed name-binding body. InnoDB maintained the reverse index `(namespace_id, blob_id, name)` within the transaction. The shared and physically split builds maintained an explicit checksummed alias row. All three kept independent receipts for successful creations and occupied names. [Clustered and secondary indexes](https://dev.mysql.com/doc/refman/8.4/en/innodb-index-types.html) · [Receipt semantics](../publish/metaserver.md#metadata-garbage-collection-and-deletion-audit)

Each figure is the median of six runs per layout and concurrency, including the median of the six per-run p99 values. Each concurrency used all six layout orders, with fresh tables per run. Serial trials created 384 distinct short names, and 64-caller trials created 4,096. Across 80,640 timed Creates, two MS service instances checked every returned ID against its name. Each run also checked matching-operation replay, changed-argument rejection, durable rejection of a second operation on an occupied name, and the row counts. For the indexed layout, a join verified every reverse-index ID against the name payload and Blob, and `EXPLAIN` selected the reverse index for ordered name pagination. No timed Create needed a retry. InnoDB recorded zero deadlocks.

At 64 callers each candidate exceeded the shared layout in three of six paired rounds. The differences between median throughputs were below 1%. At one caller the shared layout had the highest median. These runs cover small catalogs, distinct names and a single MySQL primary. A decision driven by catalog size or namespace churn needs measurements with a working set exceeding the buffer pool and concurrent link, rename, removal and GC traffic.

Benchmark SHA-256 values in table order were `442bc5ce2aa78477f696d09a1b90ca0e19716d70d9fdad49f9cdcc80a0b15fb0`, `ce97aa0797fa4033e4d9fad4c967d3ad404ffa143856258ddf50a3abd125a2af` and `bd98d6f099325aa1d0acd3c4854168caf450452387da4359b454daa96af5b73e`.

<a id="schema11-lock-optimization"></a>

## Schema 11 · Concurrent CreateBlob, route snapshots and work claiming

On 2026-11-28 (UTC+8), two MS service instances shared a private MySQL Community 8.4.13 primary over loopback TCP. The before and after builds used the schema-11 working tree based on `130b8763cbc2`, Clang 16/libc++ Release, the same 32-vCPU Xeon Platinum 8582C VM and an ext4 virtual disk. InnoDB used 16 KiB pages, a 128 MiB buffer pool, redo flush on each commit and row-based binary logging with `sync_binlog=1`. Fault injection was compiled in and disabled during measurements. Each workload started in a fresh database. Short runs alternated builds in after/before/before/after order and reversed the workloads in the second round. The service benchmark times the business call through its MySQL commit. Its two connection pools together match the client count except at concurrency one. RS placement and CS receipts are test fixtures. Work concurrency counts simultaneous callers driving ClaimWork and ReportWork directly. [Workload](../../tests/benchmarks/metaserver_mysql_bench.cc) · [Short-run results including failures](samples/metaserver/130b876-schema11-lock-optimization.csv)

| Workload | Concurrent callers | Before, ops/s | After, ops/s | Before p99, ms | After p99, ms |
|---|---:|---:|---:|---:|---:|
| CreateBlob | 1 | 191–198 | 159–195 | 12.0–12.3 | 10.3–10.9 |
| CreateBlob | 8 | 186–187 | 202–212 | 96–98 | 52–56 |
| CreateBlob | 32 | Retry budget exhausted in both runs | 209–219 | — | 194–199 |
| CreateBlob | 64 | Retry budget exhausted in both runs | 215–222 | — | 322–364 |
| OpenRead, one group | 32 | 26,929–27,457 | 25,798–25,906 | 3.4–3.8 | 4.3–5.1 |
| Empty queue poll | 16 | 21,122–21,153 | 18,563–18,809 | 2.4–2.7 | 2.4–4.6 |
| Claim and complete one seal ticket | 16 | 142–145 | 178–180 | 542–574 | 182–188 |
| Mixed, all operations | 32 | 575–628 | 807–832 | Per operation below | Per operation below |

Each range gives the extrema of two runs. P99 includes application retries. The 32- and 64-caller baseline exhausted the 30-second per-operation retry budget with MySQL error 1213 in both paired runs. A separate exploratory 32-caller baseline did complete, with 3,418 deadlocks per 1,024 creates. The 8-caller baseline recorded 2,038 and 2,054 deadlocks. The optimized short runs recorded zero. Each optimized concurrent Create run still recorded 1,023 row waits per 1,024 calls. The hot key is the namespace's Blob sequence. Single-caller throughput also varied between runs.

Mixed requests were 50% one-group OpenRead, 25% new empty Blob and 25% seal tickets (one claim and one receipt). All created names resolved back to the returned unique IDs. Each completed ticket had a distinct ID and every map covered its 4 KiB of seeded data. The two mixed runs recorded 5,759–6,239 row waits before and 804–831 after. Per-operation p99 was 141–217 ms versus 82–91 ms for Create, 6.6–8.2 ms versus 5.7–5.8 ms for OpenRead, and 642–860 ms versus 223–292 ms for work. The queue and routing paths use an extra transaction-isolation statement, visible on uncontended workloads. [MySQL isolation](https://dev.mysql.com/doc/refman/8.4/en/innodb-transaction-isolation-levels.html) · [Locking reads](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html)

For attribution, moving only the counter lock to the beginning of Create gave 184–189 creates/s at 16 callers versus 185–186 before. In those separate 256-create trials deadlocks fell from 743–830 to zero and p99 fell from 177–186 ms to 113–117 ms. The final version also publishes the five Create rows in one prepared statement. Improving the queue without changing how OpenRead read the catalog lowered worker contention but raised mixed OpenRead p99 to 92–111 ms. Reading the complete route in one repeatable-read snapshot removed that observed regression. [Intermediate results](samples/metaserver/130b876-schema11-lock-stages.csv) · [Routing snapshot](../../src/metaserver/read_map.cc)

A second experiment paused real MySQL transactions just before COMMIT. Across three repetitions per pair, different workers claimed two tickets before the first claim committed, even when the tickets belonged to the same group. A create also committed while a sparse empty queue poll was held. In all three distinct-name Create pairs, the second process still waited on the exact sequence row with `X,REC_NOT_GAP`. [After, 18 observations](samples/metaserver/130b876-schema11-locks-after.csv) · [Before, 18 observations](samples/metaserver/130b876-schema11-create-work-locks.csv)

The SHA-256 hashes of the short-run service benchmark were `341d1710a4d22a3247e717c0710138fd6071cf1f0fa4c1b56f30643eac8411df` before and `c05614b3368b5832220b15c7c0a03831f4f5b7d49559fc902c1d02217494621e` after. Short-run counts were 512 serial creates, 1,024 concurrent creates, 2,048 opens, 1,024 empty polls, 384 completed tickets and 1,024 mixed operations per trial. These working sets were designed to expose lock waits. Catalogs larger than memory and multi-host deployments require separate measurements.

**Longer service samples.** A second benchmark binary additionally sampled MySQL's SQL COMMIT statement count and cumulative time immediately outside the timed region. It used the same workload and application code. One longer run per build gave the following results. The QPS of a mixed workload is the sum of its three component rates. The dedicated server's lock counters apply once to the entire run. [Steady samples with operation p50 and p99](samples/metaserver/130b876-schema11-lock-steady.csv)

| Workload | Operations | Callers | Before → after, ops/s | Before → after p99, ms |
|---|---:|---:|---:|---|
| CreateBlob | 1,024 | 1 | 224 → 208 | 12.15 → 10.34 |
| OpenRead, one group | 262,144 | 32 | 33,319 → 32,734 | 1.70 → 1.67 |
| Empty queue poll | 131,072 | 16 | 23,440 → 21,956 | 0.85 → 0.90 |
| Mixed | 16,384 | 32 | 658 → 929 | Create 46.1 → 44.0, OpenRead 5.37 → 5.66, work 782 → 275 |

The mixed run completed 4,096 creates, 8,192 opens and 4,096 physical work tickets per build. Duration fell from 24.89 to 17.64 seconds. InnoDB counted 356 versus zero deadlocks and 114,214 versus 10,446 row waits. In the optimized serial Create run, 1,024 SQL COMMITs accumulated 2.082 seconds out of 4.917 seconds wall time, or 2.03 ms per commit and 42% of elapsed time. This includes MySQL's commit processing and durable-log waits. The remaining time includes catalog SQL, client round trips and connection management. The optimized pure open and empty poll lost 1.8% and 6.3% throughput in these longer samples. Recheck against the deployment's read/write mix before changing worker or pool sizes. Benchmark SHA-256 was `c2e5c0fbe5a8957ca317641f66d3a5c48f64db783c2c916fd5a00b60646e736b` before and `b1847f5904e99d5ef102a9255a80986afecfdeca0eded7468354005beada0bf1` after.

**SDK metadata RPC over TCP.** The separate route probe seeded 32 Blobs of 128 GiB logical size, each with 256 sealed EC UAW 8+3 groups. It started RS and MS listeners on loopback and used the SDK's metadata client for discovery, routing and response decoding. Each read verified group identity, offset and route. The fixture held 131,104 real metadata rows. MS used its default four request workers and eight MySQL connections. Each build ran two series with the order reversed, three rounds per series, 128 calls per measurement. The slash separates the median of the first series from that of the second. [All RPC and direct-service samples](samples/metaserver/130b876-schema11-lock-rpc.csv) · [SDK/MS route probe](../../tests/experiments/metaserver_mapping_probe.cc)

| SDK metadata RPC, eight callers | Before, ops/s | After, ops/s | Before p99, ms | After p99, ms |
|---|---:|---:|---:|---:|
| GetChunks, one group | 4,125 / 4,018 | 3,910 / 4,058 | 3.62 / 4.41 | 5.09 / 4.70 |
| GetChunks, eight groups | 3,125 / 3,027 | 2,818 / 2,950 | 4.33 / 4.24 | 4.69 / 4.86 |
| OpenRead, all 256 groups | 267 / 230 | 210 / 241 | 36.96 / 41.77 | 46.04 / 40.19 |

The 256-group RPC changed direction when the build order reversed. Absolute cost remains significant. The probe measured 4,848 bytes per stored group body, about 1.18 MiB across the map, and 73,226 encoded reply bytes. The eight-group RPC lost throughput in both series. Profile SQL fetch/decode, routing serialization, worker queueing and transmission before choosing a cache or a compact routing record. Mutations that change eligibility, bindings or EOF must still publish a coherent map revision. The RPC probe SHA-256 was `0bdbd7ce4c071c08772c68d1edb6ba9e37a9ceb78e942bd996eb4b54f7263762` before and `d4a18ae6a1e4286f1f4f9e45aea9eaf9fb840c8145392f6c0b7f3deaee231d25` after. [Priorities and acceptance cases](../todos/metaserver-contention.md)

**Correctness checks.** The final Clang/libc++ build passed all 72 unit cases using a private ext4 test volume with sufficient CS write headroom. Two independent MySQL connections verified that a route reader can start while an update holds the Blob and group, keep the old group revision across the commit, and see the new revision on a fresh open. The managed MySQL suite covered same-name creation, replay, lost commit replies, rollback, primary demotion and daemon crash recovery. A statement-logged primary also completed 24 claim/receipt operations. Four MS chaos seeds ran 30 trials each with 5% fault injection and hit all 13 sites. The performance measurements used the original virtual disk. [MySQL contracts](../../tests/ut/mysql_ms_test.cc) · [Crash and rollback cases](../../tests/ut/run_mysql_ms.py) · [MS chaos](../../tests/chaos/metaserver_chaos.cc)

To reproduce on a dedicated test MySQL instance, export the `KYTE_TEST_MYSQL_*` connection settings. Enable the MySQL backend for the service benchmark and `KYTE_BUILD_EXPERIMENTS=ON` for the SDK route probe.

```sh
cmake --build build --target metaserver_mysql_bench kyte_metaserver_mapping_probe
build/metaserver_bench --build-dir build --workload mixed --threads 32 \
  --iterations 16384 --warmup 0 --trials 1 --output /tmp/kyte-ms-mixed-steady
python3 tests/ut/mysql_fixture.py build/kyte_metaserver_mapping_probe --calls-per-scenario 128
```

<a id="schema11-create-work-locks"></a>

## Schema 11 · Locks shared by Blob creation and physical work

Measured on 2026-11-28 (UTC+8) using schema 11 based on `130b8763cbc2`, Clang 16/libc++ Release and a private MySQL Community 8.4.13 instance on Linux x86-64 with ext4 storage. Two processes used the production MS service and MySQL store with fixture RS and CS dependencies. A test hook paused the first process immediately before sending SQL `COMMIT`. The second process either committed while the first remained paused or appeared as a waiter in `performance_schema.data_lock_waits`. Each pair ran in three fresh schemas. Both processes committed successfully in all 18 runs. [Raw lock observations](samples/metaserver/130b876-schema11-create-work-locks.csv) · [Work claiming and completion](../../src/metaserver/maintenance.cc) · [CreateBlob](../../src/metaserver/catalog.cc)

| First transaction held at commit | Operation in the second process | Result in all three runs |
|---|---|---|
| Create a new Blob | Claim and complete an older Blob's seal ticket | Both ticket transactions committed before the create was released. |
| Record a successful seal receipt for an older Blob | Create a new Blob | Create committed before the receipt was released. |
| Claim the earliest due ticket | Claim the next available ticket | Waited on the same `Ready` primary-key record. |
| Create a new Blob | Create another, differently named Blob | Waited on the existing `Sequence("blob")` row with `X,REC_NOT_GAP`. |
| Poll an empty queue with only one Blob ever created | Create a second Blob with a larger operation ID | The new operation receipt needed an insert-intention lock in the primary index's final gap. The empty queue scan still held that gap. |
| Poll an empty queue after all three seal tickets had completed | Create a new Blob | Create committed before the empty poll was released. |

For the populated cases, the fixture created a Replica3 Blob, committed a group and closed its writer with 4 KiB of confirmed progress. Seal completion used a successful fixture CS receipt. The sparse case contained only the rows from creating one empty Blob. Its receipt was the last primary-key record. Scanning the later `Ready` prefix protected the gap above that record. The primary key gave the scan an efficient access path in both empty-queue cases. The surrounding records determined which insertions the gap could block. Holding a transaction at commit shows which operation waits. Estimating the frequency and duration of production waits requires a workload without the artificial pause. [InnoDB record and gap locks](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking.html)

<a id="schema11-index-coverage"></a>

## Schema 11 · Primary-key coverage

On 2026-11-28 (UTC+8), the Clang/libc++ Release MS driver applied schema 11 from the working tree based on `130b8763cbc2` to a private MySQL Community 8.4.13 instance on Linux x86-64, ext4 and 16 KiB InnoDB pages. Before seeding, the catalog showed two application tables and one index on each. The fixture contained 1,090,153 rows across two namespaces, including 1,048,576 group rows and 4,096 sealed mapping entries for the target Blob. The SQL probes used the storage key encoding with synthetic payloads. Foreground statements ran in serializable transactions and key-only discovery in read-committed transactions. [MS store SQL](../../src/metaserver/sql/store.cc) · [Key encoding](../../src/metaserver/sql/row_codec.cc)

All 26 `EXPLAIN` plans selected `PRIMARY` with point or range access. Each `EXPLAIN ANALYZE` iterator returned the expected number of rows. There were no table scans or filesorts in the sample. [Individual plans and counts](samples/metaserver/130b876-schema11-index-coverage.csv)

| Lookup | Rows returned by the storage iterator |
|---|---:|
| Exact name, Blob, physical unit, operation receipt or task ID | 1 each |
| Predecessor of a Blob offset | 1 |
| OpenRead mapping page, then group-ID batch | 128 per query |
| Earliest due physical task, then a 16-ticket batch in a separate probe | 1 and 16 |
| GC candidate keys, member tickets, audit keys | 32, 8 and 16 |
| Tail truncation affecting half of the target Blob's 4,096 mappings | 2,048 |

These row counts describe the SQL statements with an uncontended database. Large truncations can still retire every matching group in one transaction. Cold-page I/O, lock contention and end-to-end latency require separate measurements. [Truncation implementation](../../src/metaserver/lifecycle.cc) · [Concurrent Create measurements](#schema11-gc)

<a id="schema11-table-layout"></a>

## Schema 11 · Physical table boundaries and receipt key encodings

Measured on 2026-11-28 (UTC+8) using schema 11 based on `130b8763cbc2`, Clang 16/libc++ Release and disposable MySQL Community 8.4.13 instances on a shared Linux x86-64 host with virtual block storage. Tests used local TCP, 16 KiB InnoDB pages and the durable commit settings. The experimental binaries changed the SQL table destination within the existing MS store. Each layout used the same key bytes, encoder, transaction isolation, lock order, SQL statement count and service logic. The separate receipt-key experiment varied the key itself.

| Table layout used by the measured operation | Create/s at 16 clients | Create p99 ms | Deadlocks per 256 creates, range | OpenRead p99 ms, first / repeated pass | Repeated-pass buffer pool reads per 256 opens |
|---|---:|---:|---:|---:|---:|
| Shared `ms_records` | 187.5 | 181.9 | 686–821 | 42.69 / 38.47 | 12,992 |
| Receipt table and remaining catalog | 189.2 | 173.8 | 683–707 | 44.67 / 39.91 | 13,329 |
| Separate tables for the accessed families | 193.4 | 179.6 | 675–888 | 40.95 / 40.52 | 13,147 |

**Create.** The five-table variant used a table each for the Blob sequence, Blob, name, alias and mutation receipt. Six fresh schemas ran in forward then reverse layout order. Each schema ran 256 distinct CreateBlob calls at 1, 8, 16, 16, 8 and 1 clients. The probe retried transient responses using the same operation ID and randomized 0.1–1.1 ms delays. The table reports medians across the four 16-client runs per layout. All 9,216 logical creations committed. Each schema contained exactly 1,536 Blobs, names, aliases and receipts in the expected tables. The buffer pool was 128 MiB. The interleaved results show persistent deadlocks with every tested layout. The probe binary SHA-256 was `02507eb11549cc3b8572dbe6a3f894baa6601251954e4f540d665ca9656ccefb`. [Per-run Create samples](samples/metaserver/130b876-schema11-layout-create.csv) · [Create workload](../../tests/experiments/metaserver_gc_probe.cc)

**OpenRead.** The actual MS service read 256 sealed EC UAW 8+3 Blobs with 64 groups each. Group IDs interleaved across Blobs. The fixture held 16,384 checksummed Group bodies of 4,848 bytes (75.75 MiB in total), 16,384 mappings, 256 Blob records and 262,144 synthetic cold receipts of 160 bytes. The four-table variant stored Blob, Group, Mapping and Operation separately. Each layout copied the same bytes in clustered-key order. MySQL restarted with a 32 MiB buffer pool and buffer pool preload disabled before each arm. Each pass issued 512 GetChunks lookups for a 4 KiB range followed by 256 complete OpenRead calls at four clients. The second pass repeated the same seeded choices. The first OpenRead followed the GetChunks batch. The OS page cache could stay warm. The table reports medians from two arms per layout, including validation of Blob ID, EOF, group positions and located Chunk IDs. The service paid the cost of fetching and decoding every requested group. The shared layout had the lowest repeated-pass OpenRead p99 in this fixture. An SDK read on a cached route follows a different data path. Concurrent foreground mutations and audit or repair bursts require their own test. The probe binary SHA-256 was `c7a19b6b9b79ba6e3f63500742594549ab8c433ca43da2775247ae42f4161816`. [Per-run read samples](samples/metaserver/130b876-schema11-layout-open.csv) · [Mapping workload and validations](../../tests/experiments/metaserver_mapping_probe.cc)

**Key width.** A separate fixture inserted the same 131,072 deterministic 128-bit operation IDs, scopes and 160-byte bodies in the same order into three otherwise empty InnoDB tables. The current decimal suffix averaged 44.40 primary-key bytes including namespace and allocated 3,121 primary index pages. Encoding the low word in eight binary bytes within the generic key used 33 bytes and 2,985 pages. A typed composite key `(namespace_id, scope, op_id BINARY(16))` used 32 bytes and 2,921 pages. The generic binary form saved 4.4% of allocated pages. The typed form saved another 2.1% relative to the generic binary form. These sizes cover receipt rows only and vary with payload and insertion order. [Key measurements](samples/metaserver/130b876-schema11-receipt-key-layout.csv) · [Reference insertion workload](../../tests/experiments/metaserver_gc_layout.py)

<a id="schema11-gc"></a>

## Schema 11 · Reclamation, foreground load and indexed lookups

Tested on 2026-11-28 (UTC+8), working tree based on `130b8763cbc2`. Private MySQL Community 8.4.13, InnoDB with 16 KiB pages, loopback TCP, Linux x86-64 virtual block storage, Clang 16/libc++ Release. The catalog, checksums, transactions, lifecycle and audit file were real. RS placement and CS work receipts came from the module fixture. The foreground comparison measures MS calls. The lifecycle probe binary had SHA-256 prefix `fcd464d1ef9bc273`. The steady-state foreground and contention binary had prefix `d8de6498cb4008be`. The subsequent schema-11 change bounds the one-time historical backfill on a busy cluster.

**Reclamation.** 128 three-replica Blobs reused one name. Each created one group, wrote 4 KiB, closed the writer and session, and was deleted. Physical work drained before collection started. The probe used a one-second session grant, real database time and accelerated worker wakeups. Before collection there were 5,637 rows (888,345 encoded key/body bytes), including 2,176 undelivered audit batches and the new due and ownership indexes. After delivery and GC, 896 replay receipts, five sequences and one collector row remained, totaling 902 rows and 179,290 bytes. The schema-10 baseline retained 2,176 business-history rows in addition to its five sequences. The output file contained 5,504 row-removal events and 128 logical-deletion events, with 5,632 distinct event IDs. Encoded byte counts exclude InnoDB overhead, undo, binlogs and the external audit file. [Before/after inventory](samples/metaserver/130b876-schema11-gc-churn.csv) · [Lifecycle probe](../../tests/experiments/metaserver_gc_probe.cc)

**Upgrade and restart.** The archived schema-10 lifecycle binary (`cddbd7c61cc0edb1`) created the earlier 2,181-row catalog on a new MySQL instance. The schema-11 collector (`760144a9dbb5feae`) exited after backfilling 16 of the 768 historical work tickets. The test killed and restarted mysqld, then resumed under another collector identity. The final catalog retained five sequences, 896 operation receipts and one collector state. The ordered keys and bodies of all 901 retained business records had precisely the same SHA-256 before and after recovery. The new collector logged 2,688 distinct deletion events while cleaning the historical data and its new indexes. [Upgrade inventory at three points](samples/metaserver/130b876-schema10-to-11-restart.csv)

**Lifecycle write cost with the collector stopped.** Three paired runs compared the archived schema-10 binary with a schema-11 probe (SHA-256 prefix `e9f563efb89df027`) using the same operation IDs, name, geometry, 100-second lease and 128 single-threaded lifecycles. Both binaries included schema application and normally drained their CS work using the same fixture. Timing ended after final deletion, before starting a collector or audit relay. The median total time was 23.29 s before and 22.29 s after the change. Paired changes were +0.09%, -1.95% and -13.84%. Schema 11 persisted 2,176 audit batches, 384 due keys and 896 membership keys. These samples showed no consistent slowdown of the overall lifecycle. They include physical-task handling and shared-host timing variation, so individual delete latency and saturated write throughput need their own measurements. [Paired lifecycle samples](samples/metaserver/130b876-schema10-11-lifecycle-cost.csv)

**Foreground interference.** Each arm seeded 4,096 eligible tombstones, then issued Create, OpenRead and Sync sequentially in a 15 ms period (200 attempted calls/s). One GC worker shared the same MySQL primary in the enabled arm. Each of three off/on pairs used fresh schemas, 320 calls per method per arm, and included all calls. The table reports the median of the three run-level p99 values. The SDK-to-CS data plane, cold group-map loads and cluster-wide burst behavior require separate measurements.

| MS operation | GC idle/off p99 ms | GC active p99 ms | Change |
|---|---:|---:|---:|
| CreateBlob | 12.83 | 14.22 | +10.8% |
| OpenRead | 5.50 | 5.40 | -1.8% |
| SyncWriter | 11.59 | 9.77 | -15.7% |

Median delivered foreground throughput was 198.6 calls/s off and 200.0 on. Each active run collected 39–45 tombstones and delivered 72–86 audit events during the timed sample. The three active runs reported zero collector errors. These short, same-host runs characterize interference at the offered load. The observed 8–9 eligible tombstones/s counts simple objects. Sustainable cleanup of groups with multiple physical tickets needs a longer run against the production deletion mix. [Per-run samples](samples/metaserver/130b876-schema11-gc-foreground.csv)

**Access plans.** With 65,536 and 1,048,576 unrelated synthetic group rows, the primary-key plans visited one row for a group ID, one for a name, one for a mapping predecessor, 64 for a mapping page, 16 for a ready-work page and eight for a member page. A 32-item GC discovery visited 32 keys with a covering range scan in both fixtures. These are `EXPLAIN ANALYZE` iterator rows. The group payload used 128 bytes and was never passed to the MS decoder. This experiment measures access shape and does not estimate cold-read latency. [Query-plan samples](samples/metaserver/130b876-schema11-schema-layout.csv) · [Reproducible SQL workload](../../tests/experiments/metaserver_gc_layout.py)

**Operation key footprint.** Two additional InnoDB tables received identical 131,072 random-looking 128-bit decisions, in the same generation order, with equal scopes and 160-byte bodies. The current record key including namespace averaged 44.40 bytes. A separate table with `PRIMARY KEY(namespace_id, scope, op_id BINARY(16))` used 32 bytes. Allocated primary index size from `mysql.innodb_index_stats` was 3,121 vs. 2,921 pages in this run. The 200-page difference is 3.125 MiB (6.4%). The encoded key savings apply per row. Physical page savings vary with insertion order, occupancy and payload. [Sample](samples/metaserver/130b876-schema11-schema-layout.csv)

**Concurrent Create.** Two runs each at 1, 8 and 16 concurrent callers used the actual serializable CreateBlob transaction. Each run committed 256 distinct names with random operation IDs and a 16-connection pool. The caller retried transient rejections using the same operation ID and 0.1–1.1 ms jitter. With one caller there were zero deadlocks, 153–177 creates/s and p99 12.3–13.5 ms. With eight callers there were 518–644 deadlocks, 171–211 creates/s and p99 84–105 ms. With sixteen callers there were 754–792 deadlocks, 178–184 creates/s and p99 194–209 ms. The counter deltas come from the isolated InnoDB instance. The six runs left 1,536 Blob, name, reverse-name and operation rows in each family. In a separate reproduction, the InnoDB deadlock report captured one transaction holding a gap before an existing name key while waiting for the Blob sequence. The other transaction held that sequence and waited to insert a distinct name into the same gap. This confirms one cycle in the current transaction. The counters include all deadlocks during each run. [Contention samples](samples/metaserver/130b876-schema11-create-contention.csv)

With `KYTE_BUILD_EXPERIMENTS=ON` and the MySQL backend enabled, build `kyte_metaserver_gc_probe` and `kytestore_ut`. Supply private test MySQL credentials as for the integration tests, and run each arm in a fresh schema.

```sh
python3 tests/ut/mysql_fixture.py build/kyte_metaserver_gc_probe churn /persistent/test/gc-audit.log
python3 tests/ut/mysql_fixture.py build/kyte_metaserver_gc_probe off /persistent/test/off.log
python3 tests/ut/mysql_fixture.py build/kyte_metaserver_gc_probe on /persistent/test/on.log
python3 tests/ut/mysql_fixture.py build/kyte_metaserver_gc_probe create-contention
python3 tests/experiments/metaserver_gc_layout.py build/kytestore_ut
```

<a id="metaserver-gc-due-index"></a>

## 130b876 working tree · Access path for the proposed GC due index

At 14:35 on 2026-11-28 (UTC+8), the Clang 16/libc++ MS test driver applied and verified schema 10 on a private MySQL 8.4.13 instance on Linux x86-64, ext4 virtual storage and 16 KiB InnoDB pages. The schema contained `ms_records` with primary key `(namespace_id, record_key)` and `kyte_schema_versions` with primary key `(component)`. The test driver SHA-256 was `0e7959d3fdcd2073dfc8b928ade821e5837ead1d89927ad32f7e6ae1084f5407`. [Schema fixture](../../tests/ut/mysql_ms_test.cc) · [Result rows](samples/metaserver/130b876-gc-due-plan.csv)

The SQL probe seeded candidate keys with a proposed family tag, a big-endian time, a big-endian object ID and a one-byte kind. IDs 1 through 96 had five IDs per timestamp in each of two namespaces. The cutoff at timestamp 13 made 65 keys eligible per namespace. One namespace also held unrelated keys with the Blob family tag. Record bodies were placeholders. After `ANALYZE TABLE` at each population size, the probe ran `EXPLAIN ANALYZE` once for the first page, then verified exact result keys across all pages and an empty interval before the first timestamp.

```sql
SELECT record_key FROM ms_records
WHERE namespace_id = ? AND record_key >= ? AND record_key <= ?
ORDER BY record_key LIMIT 32;
```

The binary bounds select just the due family through the cutoff, including all object IDs sharing its timestamp. Subsequent pages use `record_key > last_key`. The probe used short READ COMMITTED reads without an index hint.

| Unrelated keys in the queried namespace | First-page access path | Actual rows returned by the index iterator | Verified page sizes |
|---:|---|---:|---|
| 1,024 | Covering range scan on PRIMARY | 32 | 32, 32, 1 |
| 65,536 | Covering range scan on PRIMARY | 32 | 32, 32, 1 |

This verifies candidate discovery on the existing physical index. The workload executed no production GC, deletion audit or concurrent foreground traffic. Foreground latency and the safe sustained collection rate require a separate load test. [GC design and acceptance criteria](../todos/metastore-retention.md)

<a id="metaserver-history-growth"></a>

## 130b876 working tree · Metadata retained after Blob deletion

Measured on 2026-11-28 (UTC+8) on Linux x86-64, ext4 virtual storage, Clang 16/libc++ Release and a disposable MySQL 8.4.13 instance with 16 KiB InnoDB pages. A probe used the production MS service, row codec and MySQL store with fixture RS and CS clients. Its SHA-256 was `cddbd7c61cc0edb126a197b09344761bbed49502e5fc39bf537593a58a44c98b`. [MS fixture](../../tests/ut/mysql_ms_test.cc) · [Raw counts](samples/metaserver/130b876-history-churn.csv)

One untimed run started from an empty namespace and ran 128 consecutive lifecycles reusing the same name. Each cycle created a 64 KiB Blob, opened a writer session, committed one group with three 16 KiB fixture units, wrote 4 KiB, closed the writer and session, and deleted the Blob. The generator supplied two 64-bit words per operation ID (seed 31057). Maintenance drained after Close and Delete. The fixture verified that all simulated physical units were gone. The final namespace contained zero live names, mappings, pending work and owners.

| Logical record | Retained rows | Key + body bytes | Source of growth |
|---|---:|---:|---|
| Operation | 896 | 179,042 | Seven mutation results per lifecycle. |
| Work | 768 | 151,680 | Three seal tickets and three delete tickets per lifecycle. The ready entries were gone. |
| Session | 128 | 5,120 | Closed sessions remained after their expiry entries drained. |
| Blob | 128 | 20,096 | Each final name removal left a tombstone. |
| Group | 128 | 66,560 | Each retired group retained its placement and decisions. |
| Physical lookup | 128 | 3,968 | The three disk bindings shared one physical Chunk ID in this layout. |
| **Historical total** | **2,176** | **426,466** | **17 rows and 3.25 KiB per deleted Blob in this workload.** |

Operation results and completed work accounted for 77.5% of historical bytes. The raw sample also includes five live sequence counters used for ID allocation. The query below measures logical encoding size. Provisioning MySQL additionally requires space for row and index overhead, page occupancy, MVCC, logs, replicas and backups. InnoDB can reuse freed pages within a table, so file length alone cannot measure collection progress. [InnoDB file-space management](https://dev.mysql.com/doc/refman/8.4/en/innodb-file-space.html) · [Proposed collection rules](../todos/metastore-retention.md)

```sql
SELECT HEX(LEFT(record_key, 1)) AS record_type, COUNT(*) AS records,
       SUM(OCTET_LENGTH(record_key)) AS key_bytes,
       SUM(OCTET_LENGTH(body)) AS body_bytes
FROM ms_records
WHERE namespace_id = ?
GROUP BY record_type;
```

<a id="blob-read-map"></a>

## 0dc0c5a working tree · Complete Blob read map size

Measured on 2026-11-25.

On November 25, 2026, at 00:23 Beijing time, the production SDK metadata Client opened a 128 GiB Blob through a real MetaServer and a private MySQL 8.4.13 instance on loopback. The fixture included 32 Blobs, each with 256 sealed 512 MiB groups, a 512 KiB EC UAW 8+3 stripe and 14 disk placements including redo. It seeded 131,104 metadata records. The probe checked every group ID, start offset and first physical read route in the returned snapshot. These are encoded sizes for one checked response per operation. The run measured routing metadata and performed no ChunkServer data IO.

| Operation | Returned groups | Response body bytes |
|---|---:|---:|
| GetChunks for one 4 KiB read | 1 detailed group | 4,537 |
| GetChunks for a range spanning eight groups | 8 detailed groups | 35,638 |
| OpenRead for a 128 GiB Blob | 256 compact groups, two response frames in one RPC | 42,488 |

The snapshot's group and slot arrays contain 39,936 bytes of elements. Each group uses two 64-bit fields and fourteen pairs of a 64-bit Chunk ID and a 16-bit disk index. Disk and node strings and endpoint hints appear once per distinct disk in each block. The difference between element bytes and wire bytes includes the target dictionaries, snapshot header, vector length fields and frame ordinals. Heap allocation overhead and transport frame headers are separate. With 128 full 1 GiB groups and the same EC policy, the array elements alone would occupy 19,968 bytes.

The test ran on Linux x86-64 with ext4 on a virtual disk, a 128 MiB InnoDB buffer pool and an unpinned shared host. The Release build used Clang 16, libc++, jemalloc, Photon and MySQL. The working tree was based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51` with the complete read-map changes. The probe binary's SHA-256 was `329ed4a3fd1ff8716de2b7c7655abcc15533b00138d8ba63e33d46acaf9d21e7`. The benchmark on November 24 exercised the earlier paged read-open protocol. [Earlier measurement](#metaserver-mapping)

To repeat the size and correctness check, configure a Release build with `KYTE_BUILD_EXPERIMENTS`, `KYTE_ENABLE_PHOTON` and `KYTE_ENABLE_MYSQL` enabled. Supply test credentials for a disposable MySQL instance.

```sh
cmake --build build-probe --target kyte_metaserver_mapping_probe
python3 tests/ut/mysql_fixture.py build-probe/kyte_metaserver_mapping_probe --check
```

The timing series can be run separately by omitting `--check`. [Probe source](../../tests/experiments/metaserver_mapping_probe.cc)

<a id="metaserver-group-fetch"></a>

## 0dc0c5a, MS record format 7 · MetaServer group-body fetch under concurrent isolation updates

Measured on 2026-11-25.

Measured November 25, 2026, on the working tree based on `0dc0c5a` with MS record format 7. The comparison ran against a private loopback MySQL 8.4.13 InnoDB instance on local virtual block storage. Both paths used the same Clang 16 / libc++ Release build, production row codec and MySQL transaction implementation. The workload measures the group-body portion of a GetChunks page. SDK transport, mapping-key lookup and physical Chunk I/O are outside the timed section.

The fixture has 64 sealed EC UAW 8+3 groups with 14 units per group. Half have an isolation record. The first serialized group occupies 4,838 bytes. One reader requests all 64 group bodies in caller order and checks their effective slot masks. A second connection toggles the first group's isolation bit and sleeps 2 ms after each committed update. Each run has eight warmups and 128 timed reads. The table records the group-body SELECT count per read and changes to the private server's InnoDB row-lock wait counter during the entire run, including warmup.

| Round | Fetch | Group SELECTs per page | P50 ms | P99 ms | Writer commits | Row-lock waits |
|---|---|---:|---:|---:|---:|---:|
| 1 | Batch | 1 | 5.08 | 10.55 | 72 | 102 |
| 1 | Point | 64 | 12.54 | 28.76 | 136 | 268 |
| 2 | Point | 64 | 13.97 | 25.01 | 136 | 271 |
| 2 | Batch | 1 | 6.31 | 10.46 | 84 | 110 |
| 3 | Batch | 1 | 4.11 | 10.03 | 67 | 95 |
| 3 | Point | 64 | 13.86 | 25.96 | 137 | 271 |

A batch uses the existing primary key `(namespace_id, record_key)` and takes shared locks for the selected keys. The writer can still wait on a reader. Each run processed the same number of reads, so run duration and completed writer transactions varied. The wait counts include waits by both participants. These measurements do not estimate cluster-wide P99.

Build the `kyte_metaserver_mapping_probe` target with MySQL, Photon and `KYTE_BUILD_EXPERIMENTS=ON`. Configure an empty scratch MySQL database and run `kyte_metaserver_mapping_probe --compare-group-fetch`. [Experiment source](../../tests/experiments/metaserver_mapping_probe.cc)

<a id="metaserver-create"></a>

## 0dc0c5a working tree · MySQL cost of creating an empty Blob

Measured on 2026-11-24.

On 2026-11-24 at 14:55 Beijing time, a private MySQL Community 8.4.13 primary ran the proposed successful CreateBlob transaction. The workspace was based on `0dc0c5a`, with C++ probe source blob `3b4813e755c8`. MySQL used persistent InnoDB tables, 16 KiB pages, READ COMMITTED sessions, `innodb_flush_log_at_trx_commit=1`, binary logging and `sync_binlog=1`. The database ran on Linux x86-64, on an ext4 virtual block device. Clang 16.0.6 with libc++ built the experiment in Release mode. It called the production MysqlPool and MysqlSession over loopback TCP using MariaDB Connector/C 3.3.19. [Experiment](../../tests/experiments/metaserver_create_probe.cc) · [Creation protocol](../discussion/chunk-creation-and-reconciliation.md#creating-a-named-empty-blob)

Each operation used a distinct name, a preassigned sequence, 128 MiB logical capacity and Replica3. Operation keys increased within each worker. A large catalog with random operation keys can have different cache behavior. One transaction claimed a durable decision, inserted the Blob, bound its name and committed. Both claims used a no-op update on duplicate keys. The fixture hashed the varying binary name and held the method, capacity and policy constant. The tables included indexes for operation expiry, writer ownership and reverse name lookup. The run warmed up with 32 creates, then committed 512 objects per scenario in each of three rounds. Each connection executed one transaction at a time. The run alternated the order of the one- and eight-connection cases.

| Round | Connections | Creates/s | Transaction p50 (ms) | Transaction p99 (ms) |
|---|---:|---:|---:|---:|
| 1 | 1 | 226.8 | 4.484 | 7.545 |
| 1 | 8 | 1,655.3 | 4.133 | 8.298 |
| 2 | 8 | 1,845.5 | 3.803 | 7.505 |
| 2 | 1 | 262.6 | 3.723 | 6.573 |
| 3 | 1 | 263.6 | 3.591 | 6.721 |
| 3 | 8 | 1,642.4 | 3.939 | 8.758 |

A steady-clock interval measured each call from just before Begin through receipt of its Commit result, including prepared statements, network round trips and connector work. Each worker acquired one pooled connection and explicitly selected READ COMMITTED before timing its creates. The throughput interval also includes worker launch and connection acquisition. The final join verified 3,104 matching objects, names and success decisions, each with a null tail and zero adopted bytes. Separate correctness checks exercised name and operation collisions on independent connections, byte-exact names and replay of the original success or conflict after name changes.

This workload measures the successful database path on a small, warm catalog. End-to-end SDK/MS transport, pool saturation, range replenishment, sustained contention on a single name, replica creation and failover require separate measurements. The historical single-disk SPDK AIO thin Create measured 3.91 ms p50 and 4.65 ms p95 for 128 MiB logical capacity across 36 observations. A three-replica write-open depends on the slowest required disk. These two experiments used different protocols and workloads. [Single-disk results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-thin-cluster-allocation.json)

To reproduce, set the disposable MySQL host, port and credentials through the standard test fixture. It creates a fresh schema for the run and drops it on exit.

```sh
cmake -S . -B build-probe -DCMAKE_BUILD_TYPE=Release -DKYTE_ENABLE_MYSQL=ON -DKYTE_BUILD_EXPERIMENTS=ON
cmake --build build-probe --target kyte_metaserver_create_probe
python3 tests/ut/mysql_fixture.py build-probe/kyte_metaserver_create_probe
```

<a id="metaserver-index-probe"></a>

## 61e674ca and schema probe · MetaServer index probe

Measured on 2026-11-24.

On 2026-11-24 (Beijing time), a private MySQL Community 8.4.13 process ran seven proposed metadata queries. The workspace was based on `61e674ca14ae` with the Blob SDK and MS design changes in progress. MySQL used InnoDB, 16 KiB pages, READ COMMITTED, one connection and session-local tables on an ext4 virtual block device. The SQL client was MariaDB 10.11.6 on Linux x86-64. Each query ran once after insertion and `ANALYZE TABLE`. The measured unit is the row count at the leaf access iterator in `EXPLAIN ANALYZE`. The run did not exercise an MS process, durable COMMIT throughput, cache eviction or contention. [Reproducible SQL](../../tests/experiments/metaserver_index_probe.sql) · [MySQL EXPLAIN ANALYZE](https://dev.mysql.com/doc/refman/8.4/en/explain.html)

The fixture has 256 Blobs, each with 255 published segments of alternating 128 and 64 MiB planned sizes and one candidate with NULL published start. It contains 65,536 segment rows, 196,608 replica placements on 256 disks, 65,536 batch receipts of 32 calls each, 196,608 Trim ranges and 65,536 scheduled tasks. Each receipt stores 640 bytes of representative detail.

The batch receipt lookups below measured an earlier design that published each append batch through MS. In the revised proposal, the SDK completes ordinary appends from CS acknowledgements and delivers the outcome through the synchronous return or asynchronous callback. The segment, placement, Trim and work-queue probes still illustrate the corresponding index access patterns. [Revised MS design](../discussion/metaserver-api-and-mysql.md)

| Lookup | Selected index and direction | Rows returned by the access iterator |
|---|---|---:|
| Segment containing an interior Blob offset | `published(blob_seq,published_start)`, reverse range | 1 |
| Next page of 16 segment starts | `published`, forward range | 16 |
| 16 placements on a disk after a Chunk ID | `by_disk(disk_id,chunk_id)`, forward range | 16 |
| Receipt for writer call 4099 | batch primary key `(blob_seq,writer_epoch,first_sn)`, reverse range | 1 |
| 16 expired batch receipts | `expiry(expires_at)`, forward range | 16 |
| Complete Trim list for one Chunk | Trim primary key `(chunk_id,first_page)`, prefix lookup | 3 |
| Claim 16 due tasks | `due(available_at,task_id)`, forward range with `FOR UPDATE SKIP LOCKED` | 16 |

All seven plans used an index without a table scan or a separate sort. The receipt lookup reads the clustered row carrying the packed call boundaries. The number of rows an access iterator emits omits B-tree traversal, physical page reads and the cost of locks held by other sessions. A production gate still needs mixed reads and writes, hot-Blob lock waits, receipt expiry, database failover and cold indexes at the intended cardinality. [MS design and acceptance criteria](../discussion/metaserver-api-and-mysql.md)

<a id="metaserver-index-probe--frozen-sdk-name-and-front-truncation-queries"></a>

### Frozen SDK name and front-truncation queries

On 2026-11-24 at 14:08 Beijing time, the extended script ran against the SDK revision `ad1c736` with the proposed MS indexes. The private MySQL Community 8.4.13 instance used InnoDB, 16 KiB pages, READ COMMITTED and an ext4 virtual block device. One MariaDB 10.11.6 client ran each query once after loading and analyzing the session-local tables. The name fixture contained 65,536 distinct binary names, 256 per Blob. The segment fixture and machine class matched the earlier test.

| Operation | Observed plan and result |
|---|---|
| Lookup one exact name | MySQL resolved the unique primary-key lookup before execution and returned one row in the plan. |
| List 16 names after `logs/128/063` | The covering `by_blob(blob_seq,blob_name)` scan emitted 17 rows. The first was `logs/128/064` and the last was `logs/128/080`, the lookahead for the next page. |
| Locate the retained segment for FTruncate | A reverse covering range scan with the current retained start as the lower bound emitted two rows. The target started at byte 18,119,393,280 and its predecessor at 18,052,284,416. The latter is the returned retained start. |

These samples measure SQL access paths. Concurrent transactions, physical reclamation, cache misses and end-to-end MS latency require separate measurements.

Run the script with a scratch schema selected and permission to create temporary tables. It uses one connection and releases the tables when the connection closes.

```sh
mysql --database="$SCRATCH_DATABASE" --batch --raw < tests/experiments/metaserver_index_probe.sql
```

<a id="metaserver-mapping"></a>

## 0dc0c5a working tree · Blob mapping lookup through MetaServer and MySQL

Measured on 2026-11-24.

### Scope and setup

The benchmark exercises the current SDK metadata Client, the MetaServer socket handler, and the MySQL store. It covers a 4 KiB random read's routing lookup, a range lookup for eight adjacent groups, and opening a large Blob for reading. Each database contains 32 Blobs with 256 sealed groups each. At 1 GiB per group, the catalog describes 8 TiB of logical data. The fixture populates the metadata without writing any ChunkServer payload. The elapsed time ends after decoding and validating the returned mapping.

| Setting | Value |
|---|---|
| Date and revision | November 24, 2026, Beijing time. Branch `main` at `0dc0c5a3c6d1661d608319ef95335abc3501ca51`, including the working-tree MS, Blob SDK and experiment changes |
| Build | Release, Clang 16.0.6 with libc++, jemalloc, MySQL and Photon enabled, SPDK and fault injection disabled |
| Binary SHA-256 | Probe `21b6ff8ade2c20ecf19d771c065c1f913e8ec8029c631cb46a793bd24473861f`, Client library `5c77338166dd697321027c3719ab796b24c5f5ca3b54eb08748da8396aabe552` |
| Host | Linux 5.15.120 on x86-64, Intel Xeon Platinum 8582C, affinity 0–31, no CPU pinning, ext4 on a virtual block device |
| Services | Real RS and MS listeners in the benchmark process. SDK metadata requests use loopback TCP. One separate MySQL Community 8.4.13 process on loopback per buffer pool size. Four MS RPC workers and an eight-connection MS SQL pool |
| InnoDB | 16 KiB pages, `O_DIRECT`, `innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`. The production MS pool selects SERIALIZABLE isolation |
| Data | EC UAW 8+3, a 512 KiB stripe, 128 MiB physical units, 14 slots including three redo units. Each group contains the sealed plan and its UAW receipts. Trim ranges and pending repair work are empty. All 32 Blobs have a fully sealed prefix and no open tail |
| Rows | 32 Blob records, 8,192 mapping records, 8,192 group records and 114,688 physical unit records. Each encoded group body occupies 4,779 bytes |

### Method

Both runs use the same binary, schema, dataset and seeds. Each configuration first warms up all three operations with 32 calls apiece. Three measured rounds rotate the order of the operations and the one- and eight-caller tests. Each round runs 2,048 single-group lookups, 1,024 eight-group lookups and 1,024 read-opens at each concurrency. Clients issue the next request when the previous request completes. All results are checked against the seeded Blob, map version, group count, group IDs, offsets, lengths and unit counts. A separate one-caller series invokes the production MS service directly against the same MySQL process. This isolates the service and store from the SDK wire path. The CSV includes this series.

The random single-group request falls entirely inside a uniformly selected group. The eight-group request covers consecutive logical groups in one metadata RPC. Read-open returns the first 64 sealed groups and a continuation cursor. The encoded response bodies occupy 4,537, 35,638 and 284,478 bytes respectively, before the RPC frame. Each request reaches MS regardless of SDK handle locality. Normal discovery and heartbeats remain active. The workload excludes CS data transfer, client-side route-cache hits, foreground metadata mutations and failover.

### Results

The 128 MiB run took place from 22:29:50 to 22:31:40 and the 16 MiB run from 22:31:45 to 22:34:01 (UTC+08:00). Each interval includes starting the services and seeding its private database. Each cell below gives the median of the three round-level measurements. Request latency is in milliseconds. Each buffer pool configuration completed 24,576 measured metadata RPCs and 12,288 direct service calls with the expected mappings.

| SDK metadata RPC | Callers | 128 MiB req/s | p50 (ms) | p99 (ms) | 16 MiB req/s | p50 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| GetChunks, one group | 1 | 974 | 1.01 | 1.84 | 587 | 1.54 | 4.61 |
| GetChunks, one group | 8 | 4,654 | 1.65 | 2.40 | 3,086 | 2.45 | 4.04 |
| GetChunks, eight groups | 1 | 468 | 1.84 | 8.99 | 224 | 3.64 | 12.24 |
| GetChunks, eight groups | 8 | 2,277 | 3.37 | 5.37 | 1,481 | 5.17 | 8.92 |
| OpenRead, 64 groups | 1 | 71 | 11.54 | 48.74 | 75 | 11.11 | 36.27 |
| OpenRead, 64 groups | 8 | 390 | 19.65 | 27.62 | 385 | 19.94 | 27.95 |

The 128 MiB run registered zero InnoDB buffer pool page reads across all timed series. With 16 MiB, the eight-caller random single-group series registered 5,118 page reads across 6,144 requests. The eight-caller read-open series registered 0 across 3,072 requests. Each open starts at the same prefix of one of 32 Blobs, so this pattern repeatedly visits a smaller set of groups. These are global InnoDB counters during each timed series. Measuring SSD latency and the state of device caches would require device-level instrumentation. The second instance reported 55,230,464 bytes for the clustered index after `ANALYZE TABLE` and zero secondary index bytes.

At one caller with 128 MiB, direct MS service p50 was 0.73 ms for one group and 6.14 ms for read-open. This increase is also present when the SDK transport and reply serialization are bypassed. Network time and shared-host scheduling can vary across runs. A larger working set, production RTTs and concurrent Checkin, rotation and Create traffic require separate testing against a target p99.

### Access path

MS orders the 17-byte mapping key by record kind, Blob ID within the namespace, and logical group start. The primary key combines the namespace with that binary key. An offset lookup seeks to the last mapping at or before the offset and scans forward within the requested range. MS then fetches each referenced group in a separate synchronous statement inside the same transaction. With no active tail, returning 64 groups uses 64 group point reads, one Blob read, two mapping reads, two primary/schema checks, a begin and a commit. Connection initialization, reset and statement preparation also contribute to latency. [ReadMap](../../src/metaserver/catalog.cc) · [MySQL storage](../../src/metaserver/sql/store.cc) · [Binary key ordering](../../src/metaserver/sql/row_codec.cc)

On the 128 MiB run, `EXPLAIN ANALYZE` on the actual table showed a reverse `PRIMARY` index range scan for the predecessor, yielding one row, and a forward `PRIMARY` index range scan yielding 64 rows for a 64-group interval. The outer limit iterators completed in 0.014 ms and 0.057 ms in those individual inspections. The request latency above includes group reads, transaction handling and transferring the reply. [MySQL execution plans](https://dev.mysql.com/doc/refman/8.4/en/explain.html)

The SDK resolves stripes locally while its handle covers the group. After a miss the current implementation replaces the handle's sealed mapping page with the returned range. Two distant reads can therefore evict each other's routes. The read-open page size, sequential group point reads and repeated unit information in sealed read replies are separate optimization targets. A batch group fetch can preserve the transaction, row validation and mapping order. A read-only route projection can keep the metadata for UAW recovery on the server. [SDK read path](../../src/sdk/blob_io.cc) · [Wire record fields](../../include/kyte/meta/record_format.h)

### Reproduction

Use a disposable MySQL server with performance schema enabled and test credentials authorized to create a temporary database and read its status counters. Configure the project with its MySQL and Photon dependencies as for a regular build. The fixture creates a fresh database and removes it after the command completes. Start MySQL with the desired buffer pool size before each run.

```sh
cmake -S . -B build-probe -DCMAKE_BUILD_TYPE=Release -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_MYSQL=ON -DKYTE_BUILD_EXPERIMENTS=ON
cmake --build build-probe --target kyte_metaserver_mapping_probe
python3 tests/ut/mysql_fixture.py build-probe/kyte_metaserver_mapping_probe
```

The 16 MiB configuration also sets `--innodb-buffer-pool-chunk-size=1M`. [Probe source](../../tests/experiments/metaserver_mapping_probe.cc) · [Per-round observations](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-24-metaserver-mapping.csv)

<a id="allocator-placement"></a>

## 5281f7e — placing ID reservations in the catalog

On 2026-11-29, 03:07–03:09 UTC, two C++ MS instances used the same local MySQL 8.4.13 primary. Both test executables were built from `5281f7e88e3b` with Clang 16 and libc++. The production layout uses `ms_id_allocator(namespace_id, id_kind)`. The experimental layout put the same four high-water marks in separate `ms_records` keys under `Table::Sequence`, with owner `id_kind + 1` and a checksummed unsigned value. Both reserved a range with the same insert-if-absent, locking point read and update in one transaction. The ordered seal decision kept its own key. The experiment changed the physical reservation implementation in a temporary build.

Each layout started with 16,000 real Blob creates in an untimed namespace (64,004 or 64,005 catalog rows), followed by 128 warm-up creates. Six paired rounds alternated layout order. Each measured invocation started two fresh MS services, used a fresh namespace in that catalog and had 16 callers. InnoDB used 16 KiB pages, a 128 MiB buffer pool, durable redo and synchronous binlog on the same host. Placement and CS were test clients. All operations completed and the service benchmark verified the results.

| Workload per round | Separate allocator, ops/s | Catalog keys, ops/s | Separate / catalog Create p99 |
|---|---:|---:|---:|
| 768 Creates, range 1,000,000, refill threshold 100,000 | 3,458 | 3,392 | 8.70 / 10.46 ms |
| 384 mixed operations, default ranges | 1,063 | 1,046 | 10.33 / 9.55 ms |
| 512 Creates, forced one-ID ranges | 411 | 408 | 270 / 316 ms |

The table reports medians of individual run rates and percentiles. Mixed throughput includes Creates, map reads and work claims/completions. The latency column selects Creates. At the default range, the six throughput ranges overlapped (3,378–3,546 and 3,213–3,496 Creates/s). The measured median difference was −1.9%, with a higher Create p99 for the shared catalog. The forced-refill result illustrates the cost of taking the same allocator row for every ID. This resident workload leaves cold index pages, recovery and primary failover unmeasured. Keep the storage-independent `ReserveIds` contract. Merging the physical tables is optional. [Raw paired trials](samples/metaserver/5281f7e-allocator-layout.csv) · [Allocator and schema](../../src/metaserver/sql/store.cc)

Executable SHA-256, separate allocator `1e03b749ac433508a5b4685c2cc53be8f2e3016312ca8ce19f9c8ea0b62a0b0b`, shared catalog `2886248cfdb6100c19215ff3838d7d4710e66e038cf264dead84f380717ed636`.
