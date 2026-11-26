# Blob mapping lookup through MetaServer and MySQL

## Scope and setup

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

## Method

Both runs use the same binary, schema, dataset and seeds. Each configuration first warms up all three operations with 32 calls apiece. Three measured rounds rotate the order of the operations and the one- and eight-caller tests. Each round runs 2,048 single-group lookups, 1,024 eight-group lookups and 1,024 read-opens at each concurrency. Clients issue the next request when the previous request completes. All results are checked against the seeded Blob, map version, group count, group IDs, offsets, lengths and unit counts. A separate one-caller series invokes the production MS service directly against the same MySQL process. This isolates the service and store from the SDK wire path. The CSV includes this series.

The random single-group request falls entirely inside a uniformly selected group. The eight-group request covers consecutive logical groups in one metadata RPC. Read-open returns the first 64 sealed groups and a continuation cursor. The encoded response bodies occupy 4,537, 35,638 and 284,478 bytes respectively, before the RPC frame. Each request reaches MS regardless of SDK handle locality. Normal discovery and heartbeats remain active. The workload excludes CS data transfer, client-side route-cache hits, foreground metadata mutations and failover.

## Results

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

## Access path

MS orders the 17-byte mapping key by record kind, Blob ID within the namespace, and logical group start. The primary key combines the namespace with that binary key. An offset lookup seeks to the last mapping at or before the offset and scans forward within the requested range. MS then fetches each referenced group in a separate synchronous statement inside the same transaction. With no active tail, returning 64 groups uses 64 group point reads, one Blob read, two mapping reads, two primary/schema checks, a begin and a commit. Connection initialization, reset and statement preparation also contribute to latency. [ReadMap](../../../src/metaserver/catalog.cc) · [MySQL storage](../../../src/metaserver/mysql/store.cc) · [Binary key ordering](../../../src/metaserver/mysql/row_codec.cc)

On the 128 MiB run, `EXPLAIN ANALYZE` on the actual table showed a reverse `PRIMARY` index range scan for the predecessor, yielding one row, and a forward `PRIMARY` index range scan yielding 64 rows for a 64-group interval. The outer limit iterators completed in 0.014 ms and 0.057 ms in those individual inspections. The request latency above includes group reads, transaction handling and transferring the reply. [MySQL execution plans](https://dev.mysql.com/doc/refman/8.4/en/explain.html)

The SDK resolves stripes locally while its handle covers the group. After a miss the current implementation replaces the handle's sealed mapping page with the returned range. Two distant reads can therefore evict each other's routes. The read-open page size, sequential group point reads and repeated unit information in sealed read replies are separate optimization targets. A batch group fetch can preserve the transaction, row validation and mapping order. A read-only route projection can keep the metadata for UAW recovery on the server. [SDK read path](../../../src/sdk/blob_io.cc) · [Wire record fields](../../../include/kyte/meta/record_format.h)

## Reproduction

Use a disposable MySQL server with performance schema enabled and test credentials authorized to create a temporary database and read its status counters. Configure the project with its MySQL and Photon dependencies as for a regular build. The fixture creates a fresh database and removes it after the command completes. Start MySQL with the desired buffer pool size before each run.

```sh
cmake -S . -B build-probe -DCMAKE_BUILD_TYPE=Release -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_MYSQL=ON -DKYTE_BUILD_EXPERIMENTS=ON
cmake --build build-probe --target kyte_metaserver_mapping_probe
python3 tests/ut/mysql_fixture.py build-probe/kyte_metaserver_mapping_probe
```

The 16 MiB configuration also sets `--innodb-buffer-pool-chunk-size=1M`. [Probe source](../../../tests/experiments/metaserver_mapping_probe.cc) · [Per-round observations](../../../tests/experiments/results/2026-11-24-metaserver-mapping.csv)
