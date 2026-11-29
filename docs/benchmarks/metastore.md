# Metastore backend performance

`metastore_bench` compares identical logical catalog operations on separate MySQL and PostgreSQL primaries and on a single embedded RocksDB TransactionDB. MS and RS default to PostgreSQL and also support MySQL. All three adapters in this benchmark exercise the storage contract inside the benchmark harness. Embedded RocksDB is available for this experiment. For the cost of the C++ MS service, including its transaction authority checks and record codec, use the [MetaServer benchmark](metaserver.md).

| Test version | Measurement | Date (UTC) |
|---|---|---|
| `5281f7e` working tree, PostgreSQL default | [RocksDB CreateBlob commit and binding costs](#rocks-create-costs) | 2026-11-29 |
| `5281f7e` working tree, MS schema 13 workload | [Local durable catalog transactions](#schema13-local-backends) | 2026-11-29 |

## Running the benchmark

The driver needs Python 3.9 or later. Install only the dependencies for the selected engines. MySQL uses the `MySQLdb` module from `mysqlclient`. PostgreSQL uses `psycopg2`. RocksDB loads `librocksdb.so` through its C ABI. Set `KYTE_BENCH_ROCKSDB_LIBRARY` to a versioned shared library if the unversioned symlink is unavailable. The build target copies the driver and its adapters together and has no compile-time dependency on these engines.

```sh
cmake --build build --target metastore_bench
# The common source-tree runner accepts the same options.
python3 tests/benchmarks/run.py metastore --help
# Default local run against the dedicated test primary selected by KYTE_BENCH_PG_DSN.
build/metastore_bench --callers 1 8 --groups 128 --output postgres.csv
# Run only the local backend. The parent directory must already exist.
build/metastore_bench --engines rocksdb --rocksdb-dir "$SCRATCH" --callers 1 8 --groups 128 --output rocks.csv

# Supply credentials for dedicated test databases in the environment before this comparison.
build/metastore_bench --engines mysql postgres rocksdb --rocksdb-dir "$SCRATCH" \
  --groups 512 --callers 1 8 32 --warmup 1 --rounds 5 --revision "$(git rev-parse HEAD)" --output catalog.csv
python3 tests/benchmarks/summarize.py catalog.csv
```

| Engine | Connection and durable settings |
|---|---|
| MySQL | Supply `KYTE_MYSQL_HOST`, `KYTE_MYSQL_PORT`, `KYTE_MYSQL_USER`, `KYTE_MYSQL_PASSWORD` and `KYTE_MYSQL_DATABASE`. Use a writable InnoDB primary with `innodb_flush_log_at_trx_commit=1`, `log_bin=ON` and `sync_binlog=1`. |
| PostgreSQL | Supply `KYTE_BENCH_PG_DSN`, or a libpq service DSN and password file. The driver checks `fsync=on`, `synchronous_commit=on` and `full_page_writes=on`. |
| RocksDB | The driver creates and removes a private subdirectory under `--rocksdb-dir` for each trial. Writes use WAL and synchronous commits. Block compression is disabled because the same synthetic values recur across records. |

The SQL user needs to create the benchmark table and read and write its records. Each trial uses a fresh namespace in `kyte_group_probe` and cleans up its own rows. The table remains available for subsequent runs. The driver exits on an occupied namespace. An interrupted process can leave its test rows in the dedicated database. With `--output`, the driver creates a CSV and a sibling `.manifest.json` with timestamps, source hashes, engine versions, durability settings and a completion flag. Without that option it writes CSV to standard output.

## What each operation measures

| Operation | Transaction boundary and verification |
|---|---|
| `create_blob` | Claim the completed operation receipt and unique name, then insert the Blob and reverse alias in one durable transaction. Blob IDs come from a local range. |
| `lookup_name` | Look up an existing binary name key and verify its Blob ID in a read-only snapshot. |
| `add_chunk_group` | Prepare a successor and its 14 physical reverse bindings, commit, then publish it in a second transaction. Publication updates the predecessor and Blob, records the ordered seal revision and publishes 14 seal tickets with two indexes per ticket. The driver measures caller time across both durable commits and records latency and retries separately for each stage. |
| `read_group` | In one read-only snapshot, fetch the Blob, seek the last mapped start at or before the requested offset and fetch and verify the sealed Group. |

The workload represents a healthy EC_UAW 8+3 rotation with three redo units and hot Chunk and task ID ranges. All callers publish different Blobs in the same namespace. Only the seal revision must advance in order across these Blobs. The adapters use the same binary keys, deterministic payloads (192-byte Blob, 4,800-byte Group), mutation receipts, key uniqueness and result checks. SQL writes run at serializable isolation. RocksDB locks individual read-for-update keys and uses a database snapshot for range reads. All range scans in this workload use read-only snapshots. Concurrent range-predicate writes would require separate validation before adopting a production adapter. [PostgreSQL transaction isolation](https://www.postgresql.org/docs/15/transaction-iso.html) · [RocksDB transactions](https://github.com/facebook/rocksdb/wiki/Transactions)

Each worker opens one connection before the timing barrier. Caller latency includes transactions, client binding overhead, database commit and backoff for confirmed lock or serialization aborts. A failed Commit with an unknown outcome terminates the trial. Each round verifies the final catalog key by key, replays all three kinds of mutation for one Blob and checks that exactly one concurrent claimant wins. A conflicting immutable batch must roll back fully. A reader must keep its old snapshot across a concurrent commit and then see the new value in a fresh transaction. RocksDB is closed and reopened before receipt replay and full verification. SQL verification uses an independent session. Timings exclude fixture creation, reconnects, verification and cleanup. [Driver](../../tests/benchmarks/metastore_bench.py) · [Catalog transactions](../../tests/benchmarks/metastore_catalog.py) · [RocksDB adapter](../../tests/benchmarks/metastore_rocksdb.py)

<a id="schema13-local-backends"></a>

## 5281f7e — local durable catalog transactions

Measured on 2026-11-29, 03:23–03:27 UTC, using the working tree based on `5281f7e88e3b`. A Linux 5.15 VM provided 32 Xeon Platinum 8582C vCPUs and one ext4 virtual block device. Both SQL servers used loopback TCP. MySQL 8.4.13 used a 128 MiB InnoDB buffer pool and synchronous redo and binlog. PostgreSQL 15.19 used 128 MiB shared buffers and synchronous WAL with full-page writes. RocksDB 7.8.3 ran inside the CPython 3.11.2 process with the same storage mount and synchronous WAL. The C bindings were mysqlclient 1.4.6, psycopg2 2.9.5 and ctypes for RocksDB.

One unreported full round preceded five measured rounds. Each cell covers 2,560 completed logical operations (512 per round). Engine order rotated each round and caller-depth order alternated. Each cell reports **operations/second / p99 milliseconds**, taking the median of the five individual rates and the five individual p99 values. Retries and backoff count toward caller latency. [Raw trials](samples/metastore/5281f7e-local-backends.csv) · [Versions, durability and exact driver hashes](samples/metastore/5281f7e-local-backends.csv.manifest.json)

| Operation | Callers | MySQL | PostgreSQL | RocksDB |
|---|---:|---:|---:|---:|
| `create_blob` | 1 | 394 / 4.07 | 1,135 / 2.48 | 921 / 2.15 |
| `create_blob` | 8 | 2,367 / 4.91 | 7,507 / 2.84 | 3,064 / 5.81 |
| `create_blob` | 32 | 5,215 / 10.30 | 6,884 / 9.37 | 5,292 / 11.90 |
| `lookup_name` | 1 | 5,552 / 1.22 | 6,436 / 0.90 | 111,655 / 0.02 |
| `lookup_name` | 8 | 8,840 / 1.96 | 15,589 / 1.24 | 18,593 / 1.43 |
| `lookup_name` | 32 | 8,446 / 8.32 | 12,028 / 5.96 | 18,126 / 5.44 |
| `add_chunk_group` | 1 | 124 / 13.75 | 197 / 11.99 | 278 / 5.28 |
| `add_chunk_group` | 8 | 205 / 74.40 | 216 / 565.86 | 292 / 136.83 |
| `add_chunk_group` | 32 | 212 / 191.44 | 224 / 1,354.68 | 327 / 422.66 |
| `read_group` | 1 | 2,483 / 1.71 | 3,324 / 1.04 | 34,185 / 0.05 |
| `read_group` | 8 | 4,843 / 3.23 | 6,697 / 2.34 | 8,218 / 2.56 |
| `read_group` | 32 | 4,332 / 14.76 | 5,793 / 10.87 | 7,055 / 10.68 |

Publication latency includes acquiring the ordered revision, writing the group state, mapping and work records, and committing. The following stage p99s are medians of the five run percentiles. Retry counts are totals over the five rounds, with 2,560 group rotations per row.

| Engine | Callers | Prepare p99, ms | Commit p99, ms | Prepare retries | Commit retries |
|---|---:|---:|---:|---:|---:|
| mysql | 8 | 11.25 | 70.08 | 0 | 0 |
| postgres | 8 | 5.83 | 564.28 | 36 | 3,075 |
| rocksdb | 8 | 6.72 | 135.28 | 0 | 0 |
| mysql | 32 | 19.26 | 188.13 | 0 | 0 |
| postgres | 32 | 55.60 | 1,323.79 | 392 | 6,899 |
| rocksdb | 32 | 22.41 | 419.50 | 0 | 0 |

PostgreSQL's Create throughput was highest at eight callers. At the same depth its 2,560 group rotations retried 36 times in Prepare and 3,075 times in Commit. Its server log identifies 2,870 serialization aborts on the locking point read of the shared seal revision. At 32 callers the same statement accounts for 6,183 of the 6,899 Commit retries. These counts match the error statement to its test namespace and revision key and exclude the deliberate duplicate-key checks. MySQL completed the same group rotations without client-visible retries and delivered the lowest group p99 at eight and 32 callers. Measure the revision critical section and the tail-latency budget on the intended primary when sizing a PostgreSQL deployment. [Per-round attribution](samples/metastore/5281f7e-postgres-revision-retries.csv)

Read figures describe cache-resident catalog lookups. Embedded RocksDB avoids a network round trip, while the shared Python interpreter, per-key native calls and thread scheduling also contribute to its concurrent results. The fixture fits in memory. This first comparison covers one database host, synthetic record payloads and a healthy group rotation. Replicated commit latency, failover, out-of-cache indexes, long-running compaction and the production MS RPC path require their own measurements.

The local Clang 16/libc++ regression run passed all 72 unit cases. All five CI chaos suites and the installed C/C++ examples passed. The MS inventory check also passed 180 trials over six seeds after the test selected the intended disk unit by physical ID and UID. Two earlier full runs timed out or returned an unknown outcome in different Blob outage scenarios. The Blob case subsequently passed on its own and in the full suite with a separate MySQL data directory on the host filesystem and the original deadlines. The cause of the earlier timeouts remains open. [Schema failure tests](../../tests/ut/metastore_test.cc) · [MySQL transaction tests](../../tests/ut/mysql_metastore_test.cc) · [MS chaos scenarios](../../tests/chaos/metaserver_chaos.cc)

<a id="rocks-create-costs"></a>

## 5281f7e — RocksDB CreateBlob commit and binding costs

Measured on 2026-11-29, 14:05:13–14:05:24 UTC, on the same ext4 virtual disk and 32-vCPU VM as the comparison above. This experiment isolates two costs in embedded RocksDB 7.8.3. Both paths prebuild the same four binary catalog records, acquire four exclusive `GetForUpdate` locks, issue four `Put` calls and commit one transaction per Blob. One path crosses the Python/native boundary for each operation. The other runs the same transaction in one native call. The WAL is enabled in both. A separate disposable run disables waiting for WAL sync to measure the cost of that durability guarantee. Each configuration uses one warmup and five timed rounds of 512 creates. The probe reopens every database and verifies all 2,048 application records after each round. A clean reopen verifies the contents only. [Probe](../../tests/experiments/metastore_rocks_create.py) · [Native transaction](../../tests/experiments/metastore_rocks_create.c) · [Raw trials](samples/metastore/5281f7e-rocks-create-ffi.csv)

| Callers | Wait for WAL sync | Per-key calls, creates/s | One native call, creates/s | Body p50, µs, per-key / native | Commit and release p50, µs, per-key / native | Total p99, µs, per-key / native |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Yes | 952 | 937 | 42 / 31 | 998 / 1,010 | 1,642 / 1,718 |
| 8 | Yes | 3,401 | 3,528 | 316 / 34 | 1,715 / 2,026 | 5,072 / 3,468 |
| 1 | No, diagnostic only | 25,896 | 41,419 | 24 / 10 | 12 / 11 | 56 / 39 |
| 8 | No, diagnostic only | 10,006 | 58,800 | 507 / 14 | 122 / 51 | 2,582 / 714 |

Cells are medians of round-level rates or percentiles. With a single caller and durable commits, both paths spend about 1 ms of the 1.05 ms median request time in commit and transaction release. With eight callers, batching native calls reduces median time before commit from 316 to 34 µs and improves durable throughput by 3.8%. Disabling the sync wait raises throughput on the eight-caller native path from 3,528 to 58,800 creates/s and changes the acknowledgement contract. These measurements identify the synchronous commit path as the dominant cost for this RocksDB workload. They do not separate device flush latency from internal WAL writer coordination or explain the entire PostgreSQL–RocksDB gap. Long-running compaction and out-of-cache lookups were outside this test. [RocksDB synchronous writes](https://github.com/facebook/rocksdb/wiki/Basic-Operations) · [RocksDB transactions](https://github.com/facebook/rocksdb/wiki/Transactions)

To reproduce with Clang 16, the RocksDB development package and a writable scratch directory:

```sh
clang-16 -O2 -std=gnu11 -fPIC -shared tests/experiments/metastore_rocks_create.c -lrocksdb -o "$SCRATCH/create.so"
python3 tests/experiments/metastore_rocks_create.py "$SCRATCH/create.so" "$SCRATCH" > "$SCRATCH/create.csv"
```

The PostgreSQL-default working tree passed all 74 unit cases with real PostgreSQL 15.19 and MySQL 8.4.13, the five local CI chaos suites, and the installed C and C++ SDK examples. The cluster suite used PostgreSQL for 14 service-fault trials, covering RS/MS restart, cold restart and writer loss. The native transaction tests include a lost acknowledgement after a durable PostgreSQL commit. [Cluster suite](../../tests/chaos/cluster_chaos.py) · [PostgreSQL transaction tests](../../tests/ut/postgres_metastore_test.cc)
