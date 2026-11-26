# MySQL cost of creating an empty Blob

On 2026-11-24 at 14:55 Beijing time, a private MySQL Community 8.4.13 primary ran the proposed successful CreateBlob transaction. The workspace was based on `0dc0c5a`, with C++ probe source blob `3b4813e755c8`. MySQL used persistent InnoDB tables, 16 KiB pages, READ COMMITTED sessions, `innodb_flush_log_at_trx_commit=1`, binary logging and `sync_binlog=1`. The database ran on Linux x86-64, on an ext4 virtual block device. Clang 16.0.6 with libc++ built the experiment in Release mode. It called the production MysqlPool and MysqlSession over loopback TCP using MariaDB Connector/C 3.3.19. [Experiment](../../../tests/experiments/metaserver_create_probe.cc) · [Creation protocol](../../discussion/chunk-creation-and-reconciliation.md#creating-a-named-empty-blob)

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

This workload measures the successful database path on a small, warm catalog. End-to-end SDK/MS transport, pool saturation, range replenishment, sustained contention on a single name, replica creation and failover require separate measurements. The historical single-disk SPDK AIO thin Create measured 3.91 ms p50 and 4.65 ms p95 for 128 MiB logical capacity across 36 observations. A three-replica write-open depends on the slowest required disk. These two experiments used different protocols and workloads. [Single-disk results](../../../tests/experiments/results/2026-11-19-thin-cluster-allocation.json)

To reproduce, set the disposable MySQL host, port and credentials through the standard test fixture. It creates a fresh schema for the run and drops it on exit.

```sh
cmake -S . -B build-probe -DCMAKE_BUILD_TYPE=Release -DKYTE_ENABLE_MYSQL=ON -DKYTE_BUILD_EXPERIMENTS=ON
cmake --build build-probe --target kyte_metaserver_create_probe
python3 tests/ut/mysql_fixture.py build-probe/kyte_metaserver_create_probe
```
