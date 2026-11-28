# ChunkServer metrics, periodic summaries and standard reporting

2026-11-17: Implemented the first version of the ChunkServer side. The AdminServer as an independent service, its forwarding, pages, and configuration storage will be handled later. Currently, it can directly connect to the user's Prometheus Remote Write receiver.

## Usage

When the remote address is not configured, a snapshot is generated and a set of INFO summary logs are printed every **30 seconds**. The local `GET /metrics` is also provided. After the remote address is configured, the same snapshot is reported through the standard Remote Write. An initial snapshot is published at startup to establish a baseline for tracking and accumulation. The periodic summary logs start from the first complete cycle.

```sh
kytestore_chunkserver /data/kyte 17000 --admin-port=17001 \
  --metrics-interval-seconds=30 \
  --metrics-cluster=production --metrics-node=chunkserver-01 \
  --metrics-remote-write-url=http://127.0.0.1:9090/api/v1/write

curl --fail http://127.0.0.1:17001/metrics
curl --fail -X PUT http://127.0.0.1:17001/config \
  --data 'metrics_interval_seconds=10'
```

To build a self-hosted Prometheus, it is necessary to enable `--web.enable-remote-write-receiver`. The remote target can be a standard entry point exposed by the AdminServer in the future, or any fully configured URL as the user desires. The first version only has one active reporting target.

| Configuration | Default value | Notes |
|---|---|---|
| `metrics-sample-every` | 64 | 0: Disable hierarchical timing; 1: Full data. N: Sampling at 1/N probability per request. Range: 0–1000000, adjustable online. |
| `metrics-interval-seconds` | 30 | 1–86400 seconds. Shared verification for CLI, environment, and online modifications |
| `metrics-remote-write-url` | Empty | Empty indicates only local logs and snapshots are output. Requires complete HTTP/HTTPS receive paths |
| `metrics-cluster` | `default` | Tag: `cluster` |
| `metrics-node` | Current host name | Tags: `instance`. The same cluster should explicitly specify a stable name that can distinguish reported instances. |
| `metrics-timeout-ms` | 2000 | Single reporting network request timeout, 1–5000 milliseconds, adjustable online. |
| `metrics-bearer-token-file` | Empty | Read Bearer token. Token not included in URL or valid configuration output |
| `metrics-ca-file` | System trust library | It is possible to specify an HTTPS CA file, always enabling certificate and hostname verification. |

For example, `KYTE_METRICS_INTERVAL_SECONDS=10`. The priority remains CLI > environment > default. The cycle, hierarchical sampling rate, and reporting timeout can all be modified online. The adjustment cycle will start counting from the moment the modification is made. Sampling and timeout are used for subsequent requests and transmissions, respectively. The startup configuration will be restored after restarting. When modifying with access fields, a full verification is performed first. If it fails, no fields will be changed. Changing only the cycle will not reset the access status. URLs, identities, and authentication are all startup parameters. Valid configurations will mask URLs and credential paths. The number of tags is limited to a maximum of 128 printable ASCII characters. The total length of cluster/node names after escaping by OpenMetrics cannot exceed 256 bytes. 128 bytes are reserved for automatically derived node names, ensuring that the maximum number of tags and major numerical values can still be output within the 296 KiB encoding budget.

The management class within the node is now named `ChunkServerAdminEndpoint`, with a configuration type of `ChunkServerAdminOptions`. The source file is `chunkserver_admin.{h,cc}`. There are no old class aliases. `AdminServer` will be reserved for future independent modules. `--admin-port` and `KYTE_ADMIN_PORT` still refer to the local management ports of the node. This entry remains IPv4 loopback-only. Remote pull requires a local collector or a controlled and authenticated proxy. The entire unauthenticated management entry cannot be made publicly accessible.

## Log and counter semantics

Output the following lines per cycle, using the same `seq` for association. These lines can be searched by `metrics_`:

| Row prefix | Contents |
|---|---|
| `metrics_summary` | Node/Cluster, Sampling Wall-clock Milliseconds, Real Window Length, Configuration Period, Current Inflight and Rejection Increments |
| `metrics_operation` | Incremental counts for request completion/failure, successful storage bytes, QPS, byte rate, average latency, and P99 bucket upper bound for each operation. |
| `metrics_stage` | Append/Read sampling numbers, duration, and P99 bucket upper bounds at each stage. Includes `sample_every` |
| `metrics_io` | Full send/receive/physical IO/selected replication boundary bytes, tail hit/miss, DMA wait, and IO error increments. |
| `metrics_io_resources` | Current DMA usage/capacity, wait increments, polling interval during sampled IO, and maximum process lifecycle value. |
| `metrics_error` | Fixed error codes and counts that occur this cycle, such as `read_past_end`, `offset_mismatch`, `out_of_memory` |
| `metrics_resources` | Total memory capacity and sub-amounts, cumulative allocation rejections, tail cache, number of metadata records, journal chunk_journal_sn, status code of the most recent cycle `chunk_meta_checkpoint`, store_fenced |
| `metrics_metadata` | Records released/prepared: Physical locators, current/potential/upper limit of metadata bytes, record limit, quota rejections, and quantities of each status, including broken_readonly and broken_not_available. |
| `metrics_delivery` | Cumulative send/success/repeat/permanent rejection, queue length, skipped/encryption failure, recent HTTP status, and success time. |

The window increments in the logs and cumulative reports come from the same set of counts. QPS and average latency are calculated based on actual intervals, and the online modification period is also correctly divided by 30. P99 represents the approximate upper bound of the interval histogram. When it reaches the last infinite bucket, `p99_unbounded=1`, and `p99_bucket_upper_us=0` does not represent zero latency. There are also clear logs for empty windows.

The number of requests is counted from the time a complete RPC header is received, including subsequent verification/acceptance failures. The completion count is incremented when the process exits. Latency covers the time after the header is received, the body is received, waiting, storage, and response sending, not just the device's latency. Idle connections without a complete header are not counted as a complete request. The successfully stored bytes are separate from the response delivery: even if subsequent network sends fail, there may still be successful IOs, so the byte count does not equate to the bytes confirmed by the client.

Remote Write uses cumulative counters and histograms, and does not reset after data is sent. The gauges represent the current value at the time of sampling. `kytestore_chunkserver_store_fenced` indicates the global isolation state after the lifecycle persistence fails, and the tag does not include the Chunk ID. It does not indicate the device is still alive: IO suspension should be judged in conjunction with `queue_depth/queue_oldest_seconds{queue="io_pending"}`, requests in flight/oldest, and IO completion counts. Sampling will also be delayed when the owner is blocked. This version reduces the number of time points and tags, does not randomly discard request statistics, and does not calculate or upload the "average value of node p99". The number of metadata records includes Deleted items that are waiting to be physically recycled or the directory to be released. The maintenance indicators share the prefix `kytestore_chunkserver_maintenance_` and the fixed tag `task`, with values including chunk_meta_checkpoint, recovery, metrics, rpc_watchdog, retention, blob_audit, tombstones, repair_scrub, root_heartbeat, meta_heartbeat. `interval_seconds` set to 0 indicates that the periodic trigger is disabled, but `chunk_meta_checkpoint` can still be triggered by full chunk events. `started_total - completed_total` can be used to determine whether requests are in transit. Combining `running_seconds`, `start_delay_seconds`, `last_status`, `failures_total`, and `duration_seconds` allows for distinguishing between scheduling delays and slow execution. Periodic summary logs use `maintenance_summary` and `maintenance_progress`. [Inspection and repair traffic metrics.](chunk-repair.md#maintainer-inspection)

`kytestore_chunkserver_chunk_meta_checkpoint_*` records the generated generation, base chunk_journal_sn, number of records, and logical file bytes, as well as the number of cycles, full segments, and empty runs. `barrier_wait_seconds` represents the time the snapshot coroutine waits for the journal writer, `barrier_hold_seconds` represents the time after acquiring the lock, and `snapshot_seconds` represents the time taken for building, synchronization, and publishing outside of the lock. All three are gauge values with the most recent valid observation. Retention records the number of pending releases, failed and released files and bytes. When a restart discovers an backlog, it is initially counted as one. The repair, reclaim, and release in recovery are counted as attempts, successes, and failures, respectively. The spdk blob reconciliation publishes results only after a complete cycle is completed. Missing and orphaned items are observation values for this cycle. The cache update count `kytestore_metrics_cached_snapshots_total` can be viewed independently of snapshot releases and remote successes.

`kytestore_chunkserver_chunk_meta_checkpoint_overlapping_appends_total` measures the number of times the writer lock is acquired and the journal Append operation is performed during snapshot construction, including background state changes. This metric can help distinguish parallel progress from final response times by considering delays in client Create/Seal/Delete operations. `kytestore_chunkserver_journal_segment_rotations_total` counts the successful segment switches, while `kytestore_chunkserver_journal_segment_rotation_seconds` indicates the time taken for the last successful segment switch.

Metadata metric prefixes are `kytestore_chunkserver_metadata_`: `records`, `preparing`, `locators`, `bytes`, `peak_bytes`, `byte_limit`, `record_limit` are measured using gauges, while `rejected_total` is a cumulative counter. `state_records{state="writable|sealed|broken|deleted"}` uses four fixed tag values. Byte metrics cover the managed container allocation for directories and locators, not RSS. The record limit constraints both types of directories, without adding their counts together. Both Deleted and unsubmitted Create instances account for their respective quotas, while failed Create instances that have reserved empty slots only account for bytes. Quota rejections are also recorded under the unified status code `metadata_limit_exceeded`. See [Capacity management](metadata-capacity.md).

`kytestore_chunkserver_recovery_pending_chunks` represents the number of Broken Chunks waiting for background review, and is included in `metadata_state_records{state="broken"}`. This value remains unchanged when re-reading fails, and decreases after successful recovery, confirmation of damage, or deletion. To track the results of isolation and review by Chunk ID, refer to the logs in `chunk_recovery_io_exhausted` and `chunk_recovery_retry_complete`.

`kytestore_chunkserver_reclaim_pending_chunks` separately counts Chunks that have been marked as Deleted and are still waiting to be physically reclaimed. The periodic `metrics_resources` logs also print `recovery_pending` and `reclaim_pending`. Logs indicating successful background reclaimation are `chunk_reclaim_complete`, along with the Chunk ID and the original Delete chunk_journal_sn.

## Threads, budgets and failures

- RPC hot paths only update fixed array counts and histograms, without assigning tags, encoding, sending network updates, or printing periodic logs.
- The host copies fixed-size snapshots to the owner. The background `kyte-metrics` thread uses the helper CPU mask, responsible for logging, encoding, Snappy, and HTTP/TLS. The background does not call the service getter exclusive to the owner.
- The snapshot queue and pending send queue each have a maximum of 4 copies. A single encoding can hold up to 296 KiB. Pending retry requests retain their original value and timestamp, and are sent in sequence. When the queue is full, new sampling points are skipped, and the cumulative business volume continues to be updated. During network retries, new snapshots, log records, and updates to the `/metrics` cache are still processed.
- Network errors, 5xx, and 429 use bounded retry. The Retry-After number can be up to 60 seconds. Other 4xx and 3xx errors result in discarding the entire batch, without following redirection or forwarding credentials to other addresses.
- No monitoring of WAL. Abnormal exit may result in loss of unreported time points. Normal exit attempts to send standard stale markers, with network latency of up to one second. SIGKILL cannot guarantee exit markers. Monitoring failure does not change the result of business requests.
- The `/metrics` endpoint serves cached OpenMetrics 1.0 text prepared in the background. It returns 503 until the first snapshot is ready, after the worker exits, or when the cached snapshot is older than 3 reporting intervals. Configure freshness and absence alerts to detect gaps.

The backend C++ allocation exceeds the existing total budget. Additionally, **16 MiB** is reserved for new native thread stacks and C library overhead during startup planning and actual billing. This reservation is for resource planning, not a hard limit on the libc/TLS allocator, nor does it equal the upper bound on RSS. A failure at the receiver end does not force the owner to reconfigure the network. The existing synchronous logger is still used for logging. Slow log devices may block the helper, and in such cases, the bounded snapshot queue will skip sampling. For bounded exit scenarios where log devices are permanently blocked, subsequent logger management will be required.

## Build and verification

When the Photon service is built, new dependencies such as Protobuf compiler/runtime, Snappy, and libcurl >= 7.85 are added. libcurl must support asynchronous DNS. The Debian development package includes `protobuf-compiler libprotobuf-dev libsnappy-dev libcurl4-openssl-dev`. The standard schema is located in `proto/prometheus/remote_write.proto`. CMake generates the code, and no manual coding of Protobuf is required for the business logic. The minimum build without Photon does not rely on these libraries, and the installed Client.so does not link with metrics, curl, Snappy, or Protobuf.

`kytestore_ut --filter metrics` covers encoding, cumulative buckets, stale data, actual RPC counts, periodic logs, online updates, recovery from encoding OOM, client-side rejection/backpressure, and TLS. Setting `KYTESTORE_TEST_PROMETHEUS=/path/to/prometheus` allows for additional verification of real Prometheus metrics, PromQL queries, and independent pull data.

Tools that directly embed in `PhotonChunkServer` need to manage the `Start/Tick/Stop` of reporters using their own host. RPC statistics do not implicitly create threads. The standalone host has completed this part of the lifecycle integration.

AdminServer, complete space/FD health metrics, cluster alerts, and logger asynchronous processing remain to be addressed later. Append/Read hierarchical statistics have been implemented as described in the next section. ClientCore queuing and file backend callbacks have not yet been timed separately. The observed performance overhead on real devices will still be evaluated separately.

## Instrumenting Append and Read by layer

`io_metrics.h` defines stages, fixed counters, histograms, resource snapshots and the request context. One pseudorandom decision samples an entire request. RPC passes the context explicitly through LocalChunkStore and ChunkFS to the SPDK completion object, avoiding thread_local state. Fixed arrays require no dynamic labels, allocations or locks on the hot path. Total request latency, business errors, byte counts and waits still cover every request. Setting `metrics-sample-every=0` disables stage timing while leaving counter overhead. A rate of 1/64 samples requests. The code neither samples each of 64 I/Os independently nor multiplies the result by 64 to claim an exact total.

| `stage` | Boundary and counting unit |
|---|---|
| `validate` | Structure verification and synchronization after the complete header. No waiting queue for synchronization |
| `receive` | Receiving the body, including incremental request CRC and cooperative relinquishment. Rejecting requests also counts |
| `request_crc` | CRC calculation for header/receive segments. Part of the receive process, no socket waiting |
| `writer_wait` | Server-side per-Chunk mutex acquisition. Read operations do not involve this lock |
| `chunk` | Total time for LocalChunkStore Append/Read, including the following storage phases |
| `tail_wait` / `tail_read` | Waiting for existing tail readers. Obtaining old tails, including cache or disk reads |
| `page_work` | Append: Page assembly/filling/CRC. Read: Page verification and payload extraction |
| `dma_acquire` | SPDK DMA loan acquisition (including pool waiting and possible allocation), separate from IO |
| `backend_io` | **Each submission**: SPDK submits to the callback entry. The file backend uses libaio for calls and returns results, including resume scheduling. |
| `io_resume` | **Each SPDK submission**: Callback entry is used to resume the coroutine. Since this observation point does not exist in the file backend, no fake 0 samples will be generated. |
| `response_crc` | Verification of response header and body, including cooperative relinquishment |
| `send` | writev send and cooperative yields. Completion means the local transport stack accepted the data. Client receipt is a separate event. |

Except for the marked per-submission phase, multiple entries in the same phase are accumulated first, and then each sampled request records a histogram sample, including the stages that the failed path has already traversed. Stages that are not entered do not generate samples. The request aggregation phase is recorded at the end of the request, and the per-submission phase is recorded when the IO is completed. Counts across reporting windows do not need to be equal. Emergency OOM/Internal responses after an exception occur are not included in the hierarchical sending timing. The request duration does not include the time spent waiting for idle connections to proceed to the next header.

There is a parent-child relationship between the stages: receive contains the request CRC, while chunk contains tail/page/DMA/IO. It is not possible to add all stages together, let alone sum the P99 values of each layer. Metadata lookup and allocation do not have independent stages and are still included in the total time of the request/chunk. Backend latency includes SPDK software and polling waits. **Not delayed by bare devices**

Export `kytestore_chunkserver_stage_duration_seconds_{bucket,count,sum}`. The fixed tags are only `operation={append,read}` and stage. The upper bounds for writer_wait and backend_io are 1/10/100 µs, 1/10/100 ms, and +Inf. For other stages, the export limits are 10 µs, 1 ms, and +Inf. The end-to-end latency of data RPC is retained for all buckets. The export limits for control RPC are 1 ms, 100 ms, and +Inf. The local sampling and window P99 for each stage use full resolution. Empty histograms start to be exported after the first observation. Periodic logs retain all sampling stages. Timed sampling is still used to report the actual IO byte count. Cumulative quantities must be expressed in rate/increase. Logs only output stages with samples in the current window. Microsecond timing may have quantization errors for very short CRCs. Small samples may not reliably determine P99. During diagnostic periods, this parameter can be reset to 1.

Total `*_receive_bytes_total` represents the bytes of the received body. `*_send_bytes_total` includes the response header. `*_read_bytes_total` / `*_write_bytes_total` represent the bytes of physically committed pages (including failed commits). `*_page_copy_bytes_total` counts the bytes involved in payload assembly and extraction, requesting private tail page snapshots, and explicit replication of batch pages. `*_tail_cache_fill_bytes_total` separately counts the bytes of page headers and valid payloads cached in the tail page. Zero filling during new slot initialization and shortening of tail pages is not included in the replication bytes. `*_staging_copy_bytes_total` counts the replication of the backend bounce buffer. This does not include internal replication by the kernel TCP, allocator, or third-party libraries. Resource metrics `tail_cache_bytes` include cache pages that have been evicted from the LRU but are still referenced by in-flight requests. Access decisions are categorized by fixed reasons={accepted, rate, inflight, memory, invalid}. Rate indicates a fixed QPS throttling, while inflight and memory indicate the number of requests or byte budget exhausted. `kytestore_chunkserver_max_qps` and `kytestore_chunkserver_max_inflight_requests` report the current configuration.

`sampled_poll_gap_*` only covers the interval between adjacent SPDK polls when sampling data IO is not completed. Idle sleep and waiting before the first poll are not included, as they are already covered by backend_io. The gauges of the DMA pool are read by the owner and placed in the snapshot, and the helper does not access the active pool or coroutine context.

For verification and write path attribution, see [Hierarchical performance report](../benchmarks/observability.md#io-layer-performance).


## Queue monitoring

The following data includes full counts and cannot be disabled with `metrics-sample-every=0`". The owner reads during snapshots, and background threads only encode snapshots. `kytestore_chunkserver_queue_{depth,peak,bytes,peak_bytes,entries_total,oldest_seconds}` has a fixed `queue` tag, without a chunk ID or request ID. An empty queue has depth/bytes/oldest set to 0, and peak represents the peak value during the process's lifecycle. Queue nodes are embedded in the stack object of existing requests/completion operations, allowing O(1) insertion and deletion without the need for additional allocation or traversal of coroutines.

| Queue / metric | Meaning in practice |
|---|---|
| `writer_wait` | Server-side requests that have been granted but are waiting for write locks with the same Chunk. Bytes represents the request length |
| `tail_wait` | Append waits for the existing end page reader to complete. Each waiter counts in bytes per page |
| `dma_wait` | SPDK DMA pool semaphore waiters. Bytes represents the entire pool buffer occupied by each waiter |
| `io_pending` | SPDK data IO is submitted to the callback. The file backend uses libaio for calls and returns, including coroutine recovery. Bytes refer to physical page bytes. |
| `io_resume` | SPDK data IO has completed the callback, but the initiated coroutine has not resumed yet. Bytes retain the corresponding IO physical page bytes. This observation point is not present in the file backend. |
| `connections` / `connection_limit` | Active TCP connections and the upper limit, including idle connections waiting for the next request header |
| `writer_chunks` | Number of Chunk locks currently held or waiting for write locks. Read does not hold this lock |
| Existing admission inflight / bytes / decisions | Approved in-flight requests and reasons for rejection. Direct rejection for admission failure, no implicit wait queue |
| `kytestore_metrics_queue_snapshots/capacity/peak/oldest_seconds` | Remote Write bounded backlog, including the head of the queue being sent/repeated. Capacity 4 |
| `kytestore_metrics_snapshot_queue_depth/capacity` | Snapshot queue from owner to helper, capacity 4. When full, increment snapshot_skips. Depth is approximate concurrent snapshots. |

The aggregated logs every 30 seconds now include `metrics_queue`, which contains the current depth/byte, oldest age, number of entries in this window, and peak lifecycle values. Even if the queue is cleared during sampling, the peak/entries metric can still detect short-term congestion. The oldest age reflects the current backlog, not the delayed completed requests. For metrics related to Remote Write, the previous owner snapshot is used. During network failures, local `/metrics` and logs can still be used for inspection.

`io_pending` refers to the unfinished data I/O operations that are visible to the application. This cannot be equated with NVMe hardware-related SQ/CQ depths. No hardware queues, kernel TCP backlogs, Photon runnable queues, or independent journal/`chunk_meta_checkpoint` helper queues are reported in this case. SPDK metadata operations are not counted as part of the data I/O queues. Instead, they should be observed in conjunction with the success status and lifecycle of journal/`chunk_meta_checkpoint`. Waiting conditions in the SDK occur within the calling process, and can be obtained through the independent `GetMetrics/GetMetricsText` functions. For more details, see [Client observability API](client-library.md#client-observability-api).

## Storage handle limits

`kytestore_chunkserver_handles_{resident,capacity,pinned,peak}` represents the current cache capacity, upper limit, number of handles used, and historical peak values. `handles_{hits,misses,evictions,busy,close_errors}_total` is the cumulative count. The tags do not include the Chunk ID. The periodic logs add `metrics_handles`, and the counts are also cumulative values throughout the lifecycle. The same spdk blob can be opened multiple times for cold reads. Different spdk blobs can be created, opened, and evicted simultaneously on the same owner. When all handles in the cache are borrowed or being closed, new requests return `Busy`. The `kytestore_chunkserver_blob_creates_inflight`, `blob_creates_peak`, and `blob_creates_limit` of each disk respectively record the number of physical creations in progress, the peak value within the process, and the upper limit. The last two items use the same `kytestore_chunkserver_` prefix. `kytestore_chunkserver_blob_creates_rejected_total` only counts the rejects due to exhaustion of creation slots. The creation phase starts from the reservation locator until the first device flush is returned. Subsequent waits for requests from the lifecycle journal can be seen in `metadata_preparing`. The periodic log `metrics_blob_creates` summarizes the current value, peak value, upper limit, and number of rejects during this cycle. The startup summary `empty_fast_paths` records the number of empty Chunks that were skipped during data scanning. `pages` only counts the read of restored data pages, excluding SPDK Blobstore's own metadata enumeration or crash-fix IO.

## Request DMA and I/O queue depth

After RPC read/write shared requests DMA pages, new fields `kytestore_chunkserver_request_dma_bytes`, `request_dma_peak_bytes`, `request_dma_capacity_bytes`, `request_dma_resident_bytes`, and `request_dma_rejected_total` (the last four fields also have the prefix `kytestore_chunkserver_`) are introduced. These fields represent active borrowing, peak lifecycle capacity, pool capacity, cache occupancy, and capacity rejection, with bytes rounded to the nearest DMA block. The periodic `metrics_request_dma` log contains these values and the incremental changes in rejected requests.

`io_wait` queue represents operations that have held requests/pages in waiting and are waiting for actual data to be stored in the IO slot. `io_pending` still only indicates that the IO has been submitted. `dma_wait` retains the semantic of waiting in the short-term IO waiting pool. Requests are processed in full, and if the quota is insufficient, the request will be rejected without a queue for partial page waiting. Page borrowing is handled through network communication, and slow connections will be reflected in the active bytes and peak values. Pages are returned after network timeouts, and the submitted IO still needs to wait for completion. For explanations of configuration and replication counts, see [DMA Page Direct Access](dma-zero-copy.md).
