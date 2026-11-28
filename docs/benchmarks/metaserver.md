# MetaServer metadata access

MySQL creation, indexes, mapping lookup, SDK open and contention with isolation updates. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| 0dc0c5a working tree | [Complete Blob read map size](#blob-read-map) | 2026-11-25 |
| 0dc0c5a, MS record format 7 | [MetaServer group-body fetch under concurrent isolation updates](#metaserver-group-fetch) | 2026-11-25 |
| 0dc0c5a working tree | [MySQL cost of creating an empty Blob](#metaserver-create) | 2026-11-24 |
| 61e674ca and schema probe | [MetaServer index probe](#metaserver-index-probe) | 2026-11-24 |
| 0dc0c5a working tree | [Blob mapping lookup through MetaServer and MySQL](#metaserver-mapping) | 2026-11-24 |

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

This workload measures the successful database path on a small, warm catalog. End-to-end SDK/MS transport, pool saturation, range replenishment, sustained contention on a single name, replica creation and failover require separate measurements. The historical single-disk SPDK AIO thin Create measured 3.91 ms p50 and 4.65 ms p95 for 128 MiB logical capacity across 36 observations. A three-replica write-open depends on the slowest required disk. These two experiments used different protocols and workloads. [Single-disk results](../../tests/experiments/results/2026-11-19-thin-cluster-allocation.json)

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

MS orders the 17-byte mapping key by record kind, Blob ID within the namespace, and logical group start. The primary key combines the namespace with that binary key. An offset lookup seeks to the last mapping at or before the offset and scans forward within the requested range. MS then fetches each referenced group in a separate synchronous statement inside the same transaction. With no active tail, returning 64 groups uses 64 group point reads, one Blob read, two mapping reads, two primary/schema checks, a begin and a commit. Connection initialization, reset and statement preparation also contribute to latency. [ReadMap](../../src/metaserver/catalog.cc) · [MySQL storage](../../src/metaserver/mysql/store.cc) · [Binary key ordering](../../src/metaserver/mysql/row_codec.cc)

On the 128 MiB run, `EXPLAIN ANALYZE` on the actual table showed a reverse `PRIMARY` index range scan for the predecessor, yielding one row, and a forward `PRIMARY` index range scan yielding 64 rows for a 64-group interval. The outer limit iterators completed in 0.014 ms and 0.057 ms in those individual inspections. The request latency above includes group reads, transaction handling and transferring the reply. [MySQL execution plans](https://dev.mysql.com/doc/refman/8.4/en/explain.html)

The SDK resolves stripes locally while its handle covers the group. After a miss the current implementation replaces the handle's sealed mapping page with the returned range. Two distant reads can therefore evict each other's routes. The read-open page size, sequential group point reads and repeated unit information in sealed read replies are separate optimization targets. A batch group fetch can preserve the transaction, row validation and mapping order. A read-only route projection can keep the metadata for UAW recovery on the server. [SDK read path](../../src/sdk/blob_io.cc) · [Wire record fields](../../include/kyte/meta/record_format.h)

### Reproduction

Use a disposable MySQL server with performance schema enabled and test credentials authorized to create a temporary database and read its status counters. Configure the project with its MySQL and Photon dependencies as for a regular build. The fixture creates a fresh database and removes it after the command completes. Start MySQL with the desired buffer pool size before each run.

```sh
cmake -S . -B build-probe -DCMAKE_BUILD_TYPE=Release -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_MYSQL=ON -DKYTE_BUILD_EXPERIMENTS=ON
cmake --build build-probe --target kyte_metaserver_mapping_probe
python3 tests/ut/mysql_fixture.py build-probe/kyte_metaserver_mapping_probe
```

The 16 MiB configuration also sets `--innodb-buffer-pool-chunk-size=1M`. [Probe source](../../tests/experiments/metaserver_mapping_probe.cc) · [Per-round observations](../../tests/experiments/results/2026-11-24-metaserver-mapping.csv)
