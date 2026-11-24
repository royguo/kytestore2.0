# MetaServer index probe

On 2026-11-24 (Beijing time), a private MySQL Community 8.4.13 process ran seven proposed metadata queries. The workspace was based on `61e674ca14ae` with the Blob SDK and MS design changes in progress. MySQL used InnoDB, 16 KiB pages, READ COMMITTED, one connection and session-local tables on an ext4 virtual block device. The SQL client was MariaDB 10.11.6 on Linux x86-64. Each query ran once after insertion and `ANALYZE TABLE`. The measured unit is the row count at the leaf access iterator in `EXPLAIN ANALYZE`. The run did not exercise an MS process, durable COMMIT throughput, cache eviction or contention. [Reproducible SQL](../../../tests/experiments/metaserver_index_probe.sql) · [MySQL EXPLAIN ANALYZE](https://dev.mysql.com/doc/refman/8.4/en/explain.html)

The fixture has 256 Blobs, each with 255 published segments of alternating 128 and 64 MiB planned sizes and one candidate with NULL published start. It contains 65,536 segment rows, 196,608 replica placements on 256 disks, 65,536 batch receipts of 32 calls each, 196,608 Trim ranges and 65,536 scheduled tasks. Each receipt stores 640 bytes of representative detail.

The batch receipt lookups below measured an earlier design that published each append batch through MS. In the revised proposal, the SDK completes ordinary appends from CS acknowledgements and delivers the outcome through the synchronous return or asynchronous callback. The segment, placement, Trim and work-queue probes still illustrate the corresponding index access patterns. [Revised MS design](../../discussion/metaserver-api-and-mysql.md)

| Lookup | Selected index and direction | Rows returned by the access iterator |
|---|---|---:|
| Segment containing an interior Blob offset | `published(blob_seq,published_start)`, reverse range | 1 |
| Next page of 16 segment starts | `published`, forward range | 16 |
| 16 placements on a disk after a Chunk ID | `by_disk(disk_id,chunk_id)`, forward range | 16 |
| Receipt for writer call 4099 | batch primary key `(blob_seq,writer_epoch,first_sn)`, reverse range | 1 |
| 16 expired batch receipts | `expiry(expires_at)`, forward range | 16 |
| Complete Trim list for one Chunk | Trim primary key `(chunk_id,first_page)`, prefix lookup | 3 |
| Claim 16 due tasks | `due(available_at,task_id)`, forward range with `FOR UPDATE SKIP LOCKED` | 16 |

All seven plans used an index without a table scan or a separate sort. The receipt lookup reads the clustered row carrying the packed call boundaries. The number of rows an access iterator emits omits B-tree traversal, physical page reads and the cost of locks held by other sessions. A production gate still needs mixed reads and writes, hot-Blob lock waits, receipt expiry, database failover and cold indexes at the intended cardinality. [MS design and acceptance criteria](../../discussion/metaserver-api-and-mysql.md)

## Frozen SDK name and front-truncation queries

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
