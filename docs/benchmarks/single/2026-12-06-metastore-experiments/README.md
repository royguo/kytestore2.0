# MetaStore experiments on PostgreSQL and FoundationDB

On December 6, 2026, the `bench/metastore-pg-fdb` branch measured the MetaServer service against PostgreSQL 17.12 and FoundationDB 7.4.8. The latest measured revision is `54d7c66`. At 64 concurrent callers, one durable transaction per new Blob sustained 19,134 creates/s on FDB and 12,937 on PG. At eight callers the same models sustained 6,504 and 11,225 creates/s respectively. The next issue is the cost of proving that a name is absent when a cold MS opens a large catalog.

## Experiment history

| Measured revision | What changed | Where to find the run |
| --- | --- | --- |
| `25e0e77` | Established a service-level baseline for named creation, opening mappings, closing writers, physical work and mixed traffic. | `baseline/short` and `baseline/long` |
| `5a56e27` | Measured point reads, scans, commit waits and conflicts per service stage. Compared ready-index layouts, receipt prefetch, separate Group evidence and Create batching. | `models/profiles` |
| `3046b82` | Compared bulk claims, a shorter Commit Proxy batching interval and a confirmed read version for Create. The service still checked all four Create records. | `scale`, `bulk`, `commit`, `latency`, `version` and `final` under `models/` |
| `92bb5ed` | Enabled native trace collection and compared 512 creates per round with 32,768. At 32 callers the four-read FDB model reached 0.58× PG on the sustained workload. | `models/shorttrace`, `models/sustained` and `models/create-trace` |
| `54d7c66` | Compared four reads, two reads, a snapshot that proves absence, and optional same-MS group commit. Added cross-MS replay, name contention and cold-catalog trials. | `create/` |

The original ordered queue concentrated contention on the first ready ticket. A bounded candidate window reduced competition while preserving the ordered recovery scan. In the Seal experiments, splitting Group evidence cut confirmation writes from 1,266 to 611 bytes per ticket while conflicts stayed near 0.36 per ticket. Writer close averaged roughly 29 point reads in the original FDB model. Independent read dependencies on that path remain a separate opportunity. [Initial baseline](../2026-12-06-metastore.md) · [Benchmark models and service workloads](../../../../tools/bench_tool/README.md#compare-physical-designs-and-profile-individual-calls)

## Optimistic named creation

A preallocated, non-reissued Blob ID makes its primary record and reverse alias private to this Create. The caller's name and operation ID can both be used on another MS. PostgreSQL submits all four rows in one `INSERT` and its primary key enforces uniqueness. Two FDB transactions issuing only `Set` on the same name both committed in the native probe, leaving two Blobs and a single binding to the last writer.

The FDB benchmark adapter can prove both the name and the operation receipt were absent at native version `V`. A Create then fixes its read version to `V`, adds exact read conflict ranges on both keys and writes the receipt, name, Blob and reverse alias in one transaction. A competing commit after `V` produces `1020 (not_committed)` and rolls back the entire losing transaction. A name already occupied before `V` requires an ordinary transactional check. A definite conflict is resolved at a fresh version. An uncertain result is replayed with the original operation ID and arguments. [FDB adapter](../../../../tools/bench_tool/metastore_fdb.cc) · [Snapshot bounds](../../../../tools/bench_tool/metastore_create_snapshot.h) · [Service replay semantics](../../../../src/metaserver/catalog.cc)

Each MS has an independent snapshot. It scans names and unscoped operation receipts at the same version, subject to a three-second refresh interval, 131,072 keys and 24 MiB of scanned data. An incomplete scan certifies no keys. A hash collision sends the request to the two-read path. The optional group-commit model coalesces up to 32 waiting calls per MS and checks for overlap within the group.

### Throughput and latency

Each trial preloaded 1,024 names, opened two fresh MS adapters and timed 32,768 distinct names. Figures are three-round medians with stage profiling disabled. Every caller waited for durable publication. The last column is the median of the 64-caller rounds' P99 latencies.

| Model | 8 callers, creates/s | 32 callers, creates/s | 64 callers, creates/s | 64 callers, P99 ms |
| --- | ---: | ---: | ---: | ---: |
| PostgreSQL | 11,225 | 14,788 | 12,937 | 24.34 |
| FDB, four point reads | 4,768 | 9,168 | 12,020 | 9.46 |
| FDB, name and receipt reads | 5,149 | 10,594 | 13,650 | 8.40 |
| FDB, snapshot and one commit per Blob | 6,504 | 13,605 | 19,134 | 6.99 |
| FDB, snapshot and group commit | 4,373 | 12,051 | 17,995 | 7.10 |

In the contended workload four distinct operation IDs used each name. Every round of 8,192 calls returned 2,048 successes and 6,144 durable `ALREADY_EXISTS` decisions. At 32 callers the single-commit snapshot model completed 7,589 decisions/s (1,897 new Blobs/s, P99 10.00 ms). PG completed 3,419 decisions/s (855 new Blobs/s, P99 27.19 ms). All outcomes were replayed after timing.

![Named Create throughput for distinct names and for four operations sharing each name](create-throughput.png)

### Where time went

Across two profiled rounds at eight callers, 65,188 of 65,536 distinct creates used the snapshot path. Average point-read wait fell from 439 to 4 µs per Create. The native commit still took 1.16 ms on average. Each round refreshed snapshots four times across the two adapters. Earlier native tracing recorded a 977 µs Commit Proxy latency and a 372 µs mean process-wide file sync in the confirmed-version model. The native and client intervals overlap and were collected in separate runs.

With 65,537 existing Blobs, both newly opened MS adapters hit the snapshot limit. All 128 timed requests completed on the checked path. The two adapters read 30.1 MiB in total, the run issued 264 point reads, and cold-start P99 reached 205.6 ms. The data separates the gain from eliminating reads on individual requests from the cost of scanning for evidence that keys are absent.

## Continue with large namespaces

The next experiment is to limit proof construction to the relevant name and receipt partitions. Both absence checks must refer to the same native version, and both exact keys must stay protected through commit. Use the two-read model as the control. Repeat the 65,537-Blob cold case, measure bytes scanned, certified attempts, durable throughput and P99, and retain the same-name, rename/reuse, cross-MS replay and lost-reply checks. The captured results cover the full-namespace snapshot and its bounded fallback. [Workload and correctness cases](../../../../tools/bench_tool/metastore_ms_workload.cc) · [Snapshot unit cases](../../../../tests/tools/metastore_models_test.cc)

## Reproduce from a checkout

The two MS instances ran in one process against real, single-host databases on the same overlay filesystem. The host had a four-core CPU quota and 32 GiB of memory. Both databases used a 128 MiB cache. PG enabled `fsync`, `synchronous_commit` and `full_page_writes`. FDB used a single process and replica with the `ssd-2` engine. All FDB models in the final Create comparison used 50 µs minimum and idle Commit Proxy batch intervals. The device model was unavailable. The Release builds used Clang and libc++, with coverage and fault injection disabled. Each manifest records its actual backend settings, measurement windows and binary hashes.

From the repository root, use a Release `build-release` directory configured for PostgreSQL and benchmarks. Set `BENCH_DATA` to an existing writable scratch directory, `FDB_ROOT` to the matching FDB C client/CLI installation prefix and `FDB_SERVER` to its `fdbserver` executable. Extract the evidence once. The recording's driver reuses the options in the selected manifests and writes results to a new output directory.

```sh
python3 -m zipfile -e docs/benchmarks/single/2026-12-06-metastore-experiments/measurements.zip build-release/metastore-record
python3 build-release/metastore-record/create/reproduce.py --repo . --build-dir build-release \
  --data-dir "$BENCH_DATA" --fdb-root "$FDB_ROOT" --fdb-server "$FDB_SERVER" \
  --output build-release/create-replay --groups steady cap
```

Omit `--groups` to replay all six Create campaigns. The standalone native probe reproduces the four blind-write and conflict-range cases on a new temporary cluster.

```sh
python3 build-release/metastore-record/create/blind_probe.py --repo . --scratch "$BENCH_DATA" \
  --fdb-root "$FDB_ROOT" --fdb-server "$FDB_SERVER"
```

## Evidence and verification

The archive contains the original per-round result CSVs for all 17 campaigns. The initial baseline covered 64,512 measured calls, the nine model campaigns covered 923,136, and the six optimistic Create campaigns covered 2,166,912 plus 89 correctness-suite runs. On `54d7c66`, formatting passed, all 93 core cases passed and 17 of 18 acceptance cases passed. The failed `io_engine_process` case recorded an `io_uring` initialization error. An independent host probe returned `EPERM`. The Create checks covered a lost successful reply, replay after reopening the store, rejection after name reuse, and conflicting arguments for one operation ID.

`provenance.json` in the archive records the original archive hashes and a hash for every per-round result table. Published manifests use a stable disk label and selected native events use a stable machine label. The native trace subset contains timing windows, metric events and per-model result and stage tables. Published bundle SHA-256 is `8eea5cabb620ea1724fa7c1a5e98753e4081665bbb1c3b6b22805ed1cfe5fcde`. [Measurements, native probes and replay scripts](measurements.zip)
