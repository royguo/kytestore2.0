# Metrics and tracing overhead

Sampling cost, queue metrics, tracing and idle wakeups. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| e835c57 working trees | [ChunkServer observability on SPDK AIO](#observability) | 2026-11-23 |
| bd095cf working trees, wire v13 | [Per-request slow tracing on SPDK AIO](#rpc-tracing) | 2026-11-22 |
| aff76b80 working trees | [Client timing, queue monitoring and latency](#client-metrics-performance) | 2026-11-17 |
| aff76b80 working trees | [ChunkServer instrumentation and aggregated-write performance](#io-layer-performance) | 2026-11-17 |

<a id="observability"></a>

## e835c57 working trees · ChunkServer observability on SPDK AIO

Measured on 2026-11-23.

Five alternating pairs ran on November 23, 2026, from 18:53:30 to 18:54:13 Beijing time. Both Release builds used Clang 16 and libc++ and included the same single-disk directory changes on top of `e835c57`. The second build made RTC event recording opt-in for tests, reused request timing and correlation data, parked the idle metrics helper and suppressed inactive log details. The server binaries, common Client and driver are identified by SHA-256. [Manifest](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-23-observability/run.json)

| SDK workload | Before MiB/s | After MiB/s | Before p50 / p99 µs | After p50 / p99 µs |
|---|---:|---:|---:|---:|
| 4 KiB Append, one caller | 7.53 | 8.18 | 499 / 996 | 466 / 991 |
| 4 KiB Read, one caller | 10.29 | 12.38 | 376 / 797 | 307 / 694 |
| 64 KiB Append, four callers | 237.87 | 257.99 | 984 / 2,084 | 906 / 1,762 |
| 64 KiB Read, four callers | 267.64 | 279.80 | 879 / 1,645 | 868 / 1,605 |

Each cell is the median of five runs for that variant. The SDK verified each Read against the payload written at that offset. Business, service and transport error deltas were zero. Device and scheduling variation was visible in individual runs. These timings show the end-to-end behavior for two workloads; they cannot isolate a per-request nanosecond cost for tracing. [All trials](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-23-observability/trials.csv)

Two independent observations measure work removed directly:

- With Remote Write unset and a 30-second reporting period, the metrics thread made 49–50 voluntary context switches during a one-second idle window before the change and zero in each of five windows afterward. The measurement uses the metrics thread's Linux `status` counters after the startup snapshot has been processed.
- With a one-second reporting period and no SDK traffic, three successive complete summaries had 39 lines each before the change and 14, 13 and 13 after it. Each former window included 13 inactive operation rows and seven inactive queue rows. Each new window contained zero rows of either kind. [Idle windows](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-23-observability/run.json)

### Workload and reproduction

Use the same Client driver and library for both servers. The workload used a fresh 192 MiB preallocated SPDK AIO image on ext4 backed by a guest virtio disk. The owner ran on CPU 8, helpers on 16 and 17, and the SDK on 9–12. Each server opened an ephemeral port and formatted its own image. The fixture verified the data writer's `O_DIRECT` flag. Production defaults included IO metrics sampling at 1/64, no Remote Write destination and no explicit trace ID.

Use `make_target`, `service`, `direct` and `drive` from the benchmark fixture, or run the client in the order below against each ready server. Reverse variant order on alternate pairs. The fixture's stats and idle measurements sit outside the timed phases. Each invocation appends, then reads and verifies every payload. In the raw CSV the server CPU ticks cover both phases of a client invocation and the idle sample covers the server instance. [Service fixture](../../tests/benchmarks/chunk_io_engines.py) · [SDK driver](../../tests/benchmarks/chunk_io_engine_client.cc)

```sh
taskset -c 9-12 "$CLIENT" "$PORT" 1 128 4096 1 run
taskset -c 9-12 "$CLIENT" "$PORT" 1 1536 4096 100 run
taskset -c 9-12 "$CLIENT" "$PORT" 4 192 65536 200 run
```

Separate correctness checks covered explicit tracing with metrics sampling disabled, interleaved connections on one Photon owner, a forced report, delayed headers, a backpressured send, protected trace fields, as well as trace propagation to repair donors and journal work. The full unit suite exercised metric export retries, sparse logs, callback placement and request errors. [Trace fixture](../../tests/chaos/rpc_trace.py) · [Metrics fixture](../../tests/ut/run_metrics_process.py)

<a id="rpc-tracing"></a>

## bd095cf working trees, wire v13 · Per-request slow tracing on SPDK AIO

Measured on 2026-11-22.

On November 22, 2026, the Release Chunk SDK and ChunkServer ran on loopback TCP against direct-I/O SPDK AIO images on `/data00` (ext4 on `/dev/vdb`). The build used wire v13, Client ABI 5 and the working tree based on main at `bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63`. Fault injection was disabled. The benchmark and Client library fingerprints, kernel, configuration and start/end times are recorded with the results. [Run metadata](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-rpc-tracing/run.json)

Four producers on four connections appended to four independent chunks, then read and verified the bytes. The owner and clients shared the affinity set 8–13 on an Intel Xeon Platinum 8582C. The benchmark uses a volatile lifecycle fixture and measures the SDK, TCP, server, page handling and spdk blob data IO. Each traced call received its own ID and a 60,000 ms threshold, enabling stage timing while keeping summary output quiet. Each configuration had five measurements, each preceded by one untimed warmup. The order alternated within pairs. Both sides sampled aggregate metrics every 64 requests.

### Short trials

From 14:44:11 to 14:44:34 CST, each producer issued 128 operations per phase. The entries below are medians across the five trial throughputs and the five within-trial P99s. Each cell lists tracing off followed by tracing on. [Individual trials](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-rpc-tracing/short-trials.csv)

| Payload | Operation | Throughput, MiB/s | P99 latency, ms |
|---|---|---:|---:|
| 4 KiB | Append | 19.40 / 19.27 | 1.483 / 1.405 |
| 4 KiB | Read | 28.28 / 25.33 | 1.182 / 1.081 |
| 64 KiB | Append | 190.71 / 186.22 | 2.523 / 2.541 |
| 64 KiB | Read | 170.26 / 170.19 | 2.585 / 2.564 |

All 20,480 measured calls issued one business RPC and one SPDK data submission. The fixture observed zero admission retries. The 64 KiB Append throughput median fell by 2.4% with every request traced. The 64 KiB Read throughput medians differed by less than 0.1%. The short 4 KiB runs varied enough that the difference of throughput medians and the median of paired differences gave opposite directions for Read.

### Longer 4 KiB trials

From 14:49:20 to 14:50:20 CST, the same five-pair comparison ran with 2,048 operations per producer per phase, after the local chaos run finished. All 163,840 measured operations issued one business RPC and one SPDK data submission. The benchmark recorded zero admission retries and zero slow summaries. [Individual trials](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-rpc-tracing/long-4k-trials.csv)

| Operation | Throughput off / on, MiB/s | P50 off / on, ms | P99 off / on, ms |
|---|---:|---:|---:|
| Append | 22.98 / 22.50 | 0.635 / 0.657 | 1.239 / 1.369 |
| Read | 28.55 / 29.50 | 0.480 / 0.483 | 1.090 / 1.024 |

Across trial medians, enabling tracing on every call lowered Append throughput by 2.1% and raised its P99 by 10.5%. Individual paired Append throughput changes ranged from −16.5% to +19.2%. The median paired Append P99 change was +0.7%. Read throughput also moved in both directions. This spread limits how precisely these trials isolate the cost of timing on this host.

### Reproduction

Run each threshold with a separate output directory on the same machine. A zero threshold in the benchmark driver selects the default wire path without trace metadata values. For a paired series, reverse the order for even pairs. Use `--bytes 65536` for the larger payload.

```sh
taskset -c 8-13 python3 tests/benchmarks/run.py chunkserver \
  --build-dir "$build_dir" --data-dir /data00/tmp --backend spdk-aio \
  --mode chunks --threads 4 --channels 4 --iterations 128 --bytes 4096 \
  --warmup 1 --trials 1 --trace-timeout-ms 60000 --output "$trial_dir"
```

Use `--iterations 2048` to reproduce the longer comparison. The separate chaos fixture exercises slow-log output with delayed IO and TCP backpressure, checks response bytes, and correlates donor and target logs during replica installation. In the seed 22681 run, an 8 MiB Read with a 50 ms threshold logged 200,481 µs elapsed and 185,357 µs in the send stage before the client received the complete response. [Trace acceptance fixture](../../tests/chaos/rpc_trace.py)

<a id="client-metrics-performance"></a>

## aff76b80 working trees · Client timing, queue monitoring and latency

Measured on 2026-11-17.

Archived on 2026-11-17. Tested builds, media and raw measurements are identified in the [build record](chunkserver-io.md#client-and-crc-provenance)

2026-11-17. This time, ClientCore will be added based on the existing server layer-by-layer structure. The default sampling rate remains 1/64. For timing fields and APIs, see [Client Library](../discussion/client-library.md#client-observability-api). For queue definitions, see [ChunkServer metrics](../discussion/chunkserver-metrics.md#queue-monitoring). The original CSV files, logs, commands, and complete product SHA-256 hashes can be found in [Evidence from this run](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-metrics/README.md).

### Findings and usage

- The default sampling is relative to only counting, with the median throughput changing by -0.7% to +5.5% in six read-write scenarios, and the P99 variation ranging from -7.2% to +1.7%. Occasional faster results in positive or negative directions and for full sampling indicate that short-term noise cannot be ignored, and positive values should not be considered as optimization gains.
- Compared to the previous complete product, the default configuration has a throughput change of -3.9% to +1.6%. The P99 times for the three write scenarios have increased by approximately 4.5%, 6.0%, and 4.9% respectively. There is a cost associated with observation, and it cannot be claimed that there is "zero delay impact." The P99 time for single chunk aggregation write has decreased from 2.294 ms to 2.398 ms, with a full sample time of 2.654 ms (a relative increase of +15.7% compared to before the change). The 1/64 default setting is retained, and the full sample time is used for short-term diagnostics. If less timing overhead is required, this setting can be set to 0, while the queue and full count settings remain.
- The new metric will primarily be measured for ClientCore: when 32 callers use 2 channels, the average time for cross-Chunk writes accounts for 86% to 92% of the ClientCore request times in the queue. The aggregation takes only about 0.5 to 1.2 microseconds per group. It is necessary to judge based on the queue depth, oldest age, channel occupancy, and latency time. Do not directly consider API P99 as a measure of storage latency.
- The aggregation write with Chunk still has only one writer. This observation indicates 1 active channel and a peak queue of 28-32 requests. However, the peak values of server-side writer_wait/ DMA wait are both 0. This is due to the established client-side serial aggregation semantics, not server-side write lock congestion.
- This round only involves SPDK malloc + loopback. It does not represent real NVMe, network, or long-term continuous reporting and acceptance. NVMe SQ/CQ, kernel backlog, Photon runnable, journal/checkpoint helper queues are still not subdivided, and it cannot be claimed that all queues have been covered.

### Comparison method

Four complete benchmark sets and corresponding Client `.so` files: before refers to the server-side layered version before this round began. Counters/default/all sets the client sampling to 0/64/1. All three sets are from the same current binary. The server-side sampling for all groups is fixed at 64, with the same CRC, 1 MiB collaboration granularity, 2 channels, 64 fragment upper limit, and 4 MiB aggregate target. No modifications were made to wire, disk format, ACK, or Read/Append semantics, and network CRC was not disabled.

Each workload had one warm-up and five measured runs in rotating order. Processes ran sequentially, with no concurrent build or UT. The owner was pinned to CPU 0. ClientCore and 32 caller threads used CPUs 1–31. Each run wrote and read 256 MiB each, using 32 × 128 operations at 64 KiB or 32 × 8 at 1 MiB. Each process started with a fresh device and a volatile lifecycle. These runs measured no durability guarantees. Every Read checked content. Automatically assigned offsets were checked for gaps and overlaps. The measured samples recorded 0 Busy retries and DMA waits.

The following table shows the median values for five rounds, with percentages being the ratios of the medians. In the 1 MiB scenario, there are only 256 requests per round, and the P99 value is susceptible to a few slow requests. The complete P50/P99 values, values per round, CPU, and RSS (including simulated devices) are provided in CSV format. These are not online SLA or overhead limits. The background reporter is not enabled, and the table measures the timing/queue statistics for the hot path. The overhead for periodic logging/reporting needs to be measured separately.

### Throughput (MiB/s)

| Scenario / operation | Before the change | Counters only | Default 1/64 | Full instrumentation | Default versus before the change |
|---|---:|---:|---:|---:|---:|
| Aggregated 64 KiB writes to one Chunk | 1538.0 | 1472.5 | 1495.1 | 1421.3 | -2.8% |
| Aggregated 64 KiB reads from one Chunk | 1818.0 | 1823.7 | 1836.5 | 1811.0 | +1.0% |
| 64 KiB writes across 32 Chunks | 1752.4 | 1695.5 | 1683.8 | 1731.9 | -3.9% |
| 64 KiB reads across 32 Chunks | 1978.7 | 1838.9 | 1940.3 | 1923.7 | -1.9% |
| 1 MiB writes across 32 Chunks | 2524.3 | 2437.3 | 2484.2 | 2537.1 | -1.6% |
| 1 MiB reads across 32 Chunks | 2484.1 | 2525.7 | 2524.5 | 2571.8 | +1.6% |

### SDK API P99

| Scenario / operation | P99 before the change | Counters-only P99 | Default P99 | Full instrumentation P99 | Default versus before the change |
|---|---:|---:|---:|---:|---:|
| Aggregated 64 KiB writes to one Chunk | 2.294 ms | 2.391 ms | 2.398 ms | 2.654 ms | +4.5% |
| Aggregated 64 KiB reads from one Chunk | 1.405 ms | 1.377 ms | 1.401 ms | 1.442 ms | -0.3% |
| 64 KiB writes across 32 Chunks | 1.482 ms | 1.547 ms | 1.571 ms | 1.479 ms | +6.0% |
| 64 KiB reads across 32 Chunks | 1.352 ms | 1.423 ms | 1.321 ms | 1.420 ms | -2.3% |
| 1 MiB writes across 32 Chunks | 11.723 ms | 12.970 ms | 12.299 ms | 12.629 ms | +4.9% |
| 1 MiB reads across 32 Chunks | 15.637 ms | 13.482 ms | 13.145 ms | 13.508 ms | -15.9% |

API P99 captures the precise timing of all user calls. Hierarchical histograms only provide approximate distributions for fixed buckets and cannot be substituted for each other.

### What the new timings show about writes

The following will combine the results of five rounds of full sampling and calculate the average, in units of us. The original requests and the aggregated results are counted separately; **These intervals overlap and cannot be added directly**

| Scenario | total per request | queue_wait per request | execute per request | caller_resume per request | select per batch | request_crc per batch | CRC work alone per batch | response_wait per batch |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Aggregation of single Chunk of 64 KiB | 1382.1 | 508.5 | 724.4 | 121.5 | 1.22 | 129.2 | 127.4 | 370.2 |
| 32 Chunk 64 KiB | 1105.6 | 947.6 | 69.2 | 84.8 | 0.50 | 7.79 | 7.54 | 47.5 |
| 32 Chunk 1 MiB | 11096.8 | 10207.1 | 774.9 | 114.4 | 0.94 | 73.9 | 71.8 | 590.2 |

In the aggregation scenario, 4096 requests are distributed into 261 to 269 groups, with an average of approximately 15.45 requests per group. The shared CRC is recorded only once. On the sending side, the processing of pure CRC work every 256 MiB takes an average of approximately 33.8 ms, while the total CRC phase takes approximately 34.3 ms, with a difference of approximately 0.5 ms. This supports the previous judgment that "the cost of CRC scanning is significantly lower than that of collaboration," but it still does not accurately reflect the historical reduction of -16.2%. `response_wait` includes server reception, CRC processing, ChunkFS/IO, response generation, and scheduling, and does not solely represent network RTT or raw device latency.

During the writing phase, the peak IO pending values are 1 / 1 / 2 in sequence. Both DMA wait and server writer wait are 0. For reading, a maximum of 2 channels are used simultaneously, and the peak IO for applying data is 2. This does not fully drive the hardware's deep queue, so it cannot be claimed that concurrent reading has reached the device's limit. The next step is to independently evaluate the number of channels and the combination of fragment CRCs. The same chunk should not rely solely on increasing the number of channels to break the single writer's contract.

### Verification and remaining limits

- Debug 43/43, Release 40/40, Minimum build 10/10. Independent C/C++17 consumer after installation 1/1, 20 C export symbols and client dependency boundaries passed.
- Clean count, only running UT: Production line coverage rate 5065/5344 = **94.78%**, functions 96.9%, branches 57.8%. The 90% threshold refers to the line coverage rate.
- Blockage/Fault testing covers client queueing, aggregation counting, sampling shutdown, request/byte rejection, OOM for read allocation, queue timeout, cleanup after shutdown. Phase injection distinguishes between execute/CRC/send. Observable and zeroed out are the real DMA pool exhaustion, SPDK poll/resume delay, server-side writer wait, and end-of-page reader blocking.
- Real Prometheus verifies Remote Write, server-side and SDK OpenMetrics capture/PromQL. Remote Write 503/429/4xx, backlog limit, TLS, encoding OOM continue to pass.
- The text for the server-side maximum tag/maximum count fixture is 211461 bytes, maintaining a upper bound of 256 KiB. The SDK text has a fixed upper bound of 128 KiB.
- The current value/oldest age of the queue is reflected in the snapshot at that time. The peak represents the peak value during the lifecycle and should not be considered as a single window peak. The number of samples across requests, groups, or periods does not need to be equal.

[Test evidence](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/ut/results/2026-11-17-client-metrics/README.md).

<a id="io-layer-performance"></a>

## aff76b80 working trees · ChunkServer instrumentation and aggregated-write performance

Measured on 2026-11-17.

Archived on 2026-11-17. Tested builds, media and raw measurements are identified in the [build record](chunkserver-io.md#client-and-crc-provenance)

2026-11-17, the own code was executed on the uncommitted workspace based on `aff76b80c418c635d5ebea9f741352868b374512`. This round of operations included Append/Read hierarchical statistics, default request sampling 1/64, resource/copy counts, standard exports, and periodic summary logs. [Semantics and configuration](../discussion/chunkserver-metrics.md#instrumenting-append-and-read-by-layer); [Raw results and runtime SHA](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-io-layers/README.md).

### Findings

1. History **-16.2%** comes from the full comparison of the old and new links after the entire RPC CRC transformation. This is not a benchmark for the pure CRC algorithm. The SHA values of the two sets of complete binaries and Client `.so` are consistent with historical records. The five rounds of interleaved testing resulted in a **-2.1%**, which did not stabilize the -16.2% reduction. Historical results should be retained, but this range should not be considered a stable and reproducible version of the rollback.
2. Experimental confirmation of control variables for the current version: **Network payload CRC scanning and its impact on the serial critical path of individual Chunks is a significant cost** Additionally, the network body CRC at both the Client/Server ends is omitted. The aggregated write throughput increases by 34.1%, and the write time for entire 256 MiB segments is reduced by approximately 44 ms, while the process CPU time is reduced by about 32 ms. The experiment retains the fast disk page CRC. This explains why adding network protection may slow down single Chunk aggregated writes. It does not accurately reflect the historical reduction of -16.2%.
3. In this scenario, the main bottlenecks are: DMA pool exhaustion, write locks on the same Chunk server, read operations for the last page written to disk, and recovery of the completion coroutine. The specific issues include: DMA waiting, tail miss, and backend staging copies being 0. The cumulative wait time for write locks is only a few milliseconds.
4. The scale-out of the collaboration granularity from 1 MiB to 64 MiB results in a increase of only +1.9%. This is far less than the change caused by eliminating network CRC, and it may also affect the fairness of small IO operations. Therefore, the 1 MiB granularity used in production is retained. There are no switches to turn off CRC, old protocols, or large-granularity scheduling in production.

### Scope of the experiment

- It refers to **SPDK malloc bdev, loopback TCP, volatile benchmark lifecycle**. Not the performance of physical NVMe, cross-machine networking, durability in case of power loss, or a fully standalone Host.
- Owner is fixed at CPU 0. ClientCore and 32 call threads use the remaining allowed CPUs 1–31. Processes are executed serially, and no construction or UT operations are performed simultaneously during measurement. Each group undergoes one round of preheating followed by five rounds of cyclic permutation.
- The historical fixture allows writing/read of 64 MiB per operation. The current sampling and isolation experiments have been extended to 256 MiB per operation.**Absolute throughput is not compared across fixtures** Each operation involves a new process and new device, and still includes the cost of cold cache and initial bounded tracing filling.
- Every Read verified the payload. Aggregated writes verified that assigned offsets neither overlapped nor left gaps. Only a confirmed Busy was retried, and the wait counted toward latency. The measured SPDK runs below recorded 0 Busy responses and DMA waits.
- Timed sampling retains full counts; "off" does not mean "all monitoring with zero overhead". The reporter helper is not enabled by default. Therefore, this set of data measures the cost of instrumentation on the hot path, and does not replace slow log devices, remote receiving endpoints, or the continuous stress acceptance reported every 30 seconds.
- CPU represents the CPU seconds of the entire process. RSS is at a high level, including simulated devices. SDK P99 comes from all API calls, which is different from the approximate P99 in the hierarchical histogram. This is just a local five-round observation, not the online SLA or the upper limit of noise-free overhead.

### Sampling cost

Five-round median, unit: MiB/s. 64 KiB per thread, 128 times; 1 MiB per thread, 8 times. Total of 32 threads.

| Scenario | Stage timing off | Default 1/64 | Default versus off | All stages timed |
|---|---:|---:|---:|---:|
| Aggregate write per Chunk / 64 KiB Append | 1523.9 | 1492.9 | -2.0% | 1527.6 |
| Read per Chunk / 64 KiB | 1816.8 | 1790.8 | -1.4% | 1773.0 |
| 32 Chunk / 64 KiB Append | 1722.6 | 1715.0 | -0.4% | 1707.3 |
| 32 Chunk / 64 KiB Read | 1955.3 | 1920.7 | -1.8% | 1887.8 |
| 32 Chunk / 1 MiB Append | 2453.7 | 2374.3 | -3.2% | 2425.0 |
| 32 Chunk / 1 MiB Read | 2464.2 | 2431.5 | -1.3% | 2481.7 |

The full data is not always slower than the sampled data, indicating that there is still scheduling/caching noise in throughput measurements. It is not possible to infer the exact timing cost of instructions based on individual differences. By default, the sampled data shows the following results: for single Chunk write operations, the P99 time is 2.474→2.440 ms, and the CPU usage is 0.318→0.315 s. For 32 Chunks/1 MiB write operations, the P99 time is 12.204→12.825 ms, and the CPU usage is 0.183→0.184 s. The median difference in RSS is approximately 0.2–1.3 MiB, and no monitoring memory queue was observed as the request volume increased. The P50/P99 values, CPU usage, RSS, RPC/IO counts, and throughput ranges for all scenarios are stored in `medians.csv` and `results.csv`. It is not possible to solely focus on the favorable aspects of the data.

### Reproducing the earlier regression

Only replaying the historical binary data that match SHA, without adding compatible code for the current protocol.

| End-to-end revision | Historical median of three runs | Median of these five runs | Scope of this run | Median SDK P99 in this run |
|---|---:|---:|---:|---:|
| Before the RPC CRC change | 1549.0 | 1459.9 | 1366.7–1503.2 | 2.379 ms |
| After the RPC CRC change | 1298.2 | 1428.8 | 1346.1–1480.9 | 2.537 ms |

The historical load was only 64 MiB per time point, with the write phase taking about a few dozen milliseconds. The test ranges for the two versions overlapped. The new data indicates that the **The size of the regression varied**. There is no evidence that the difference can be attributed solely to a certain scheduling function or monitoring code. Hierarchical monitoring was introduced after the historical degradation, and it cannot have been a cause of that degradation as well.

### Controlled comparisons

The same current implementation, same parameters, full hierarchical timing. Modifications are only made on the isolated source code copy in `/tmp`. The 56-byte v3 header, header CRC, disk CRC, aggregation algorithm, DMA batch, and data verification are retained. "No network body CRC" eliminates the calculation of payload verification for sending/receiving. This is not a deployable version.

| Variable | Append MiB/s | Relative to normal | SDK P99 | Process CPU / 256 MiB | RPCs / SPDK submissions |
|---|---:|---:|---:|---:|---:|
| Normal CRC, 1 MiB collaboration | 1477.6 | Baseline | 2.584 ms | 0.321 s | 275 / 1199 |
| No network body CRC, 1 MiB collaboration | 1981.0 | +34.1% | 2.161 ms | 0.289 s | 278 / 1198 |
| Normal CRC, 64 MiB collaboration | 1505.6 | +1.9% | 2.488 ms | 0.319 s | 274 / 1197 |
| No network body CRC, 64 MiB collaboration | 1942.7 | +31.5% | 2.196 ms | 0.287 s | 275 / 1202 |

4096 SDK Append operations are converted to approximately 274 Append RPC calls (with the first GetInfo call included in the RPC count), and each RPC involves about 15 segments. The number of requests is almost constant compared to the number of disk writes, so the change is not due to "many more requests being combined" or "much less disk writing". The serialization of mutations by Single Chunk ClientCore does not result in the server writing to the same chunk in parallel just because of the increased number of channels.

Normal version full layering, 256 MiB Append. Median time for each round of accumulation:

| Measurement | Cumulative value | Interpretation |
|---|---:|---|
| Receive | 54.84 ms | Includes receiving wait, CRC, and collaboration relinquishment |
| Request CRC | 12.89 ms | Receive sub-items. Approximately 0.10 ms without body CRC |
| Total ChunkFS time | 48.37 ms | Parent stages for the following page/DMA/IO |
| Page work | 24.55 ms | Payload replication, filling, and disk page CRC |
| DMA acquire | 0.104 ms | 0 waits |
| SPDK submit→callback | 20.45 ms | Software Blobstore/malloc/poll paths, not NVMe latency |
| Callback→fiber resume | 1.30 ms | About 1199 submissions in total |
| Server-side writer mutex acquisition | 0.013 ms | Close to no competition. Not client queue waiting |

These are the cumulative values at the parent-child stages, and they cannot be added together directly. Currently, there is no independent time consumption for the ClientCore queue, aggregation selection, or sender CRC. Therefore, the remaining end-to-end time cannot be automatically labeled as "network latency." The control variable experiment has isolated the combined effects of the body CRCs on both ends, but the effects of the sender/receiver and cache have not been accurately separated yet.

Physical write byte count: 269,950,976, relative to the logical byte count of 268,435,456, approximately +0.56%. Page encapsulation and tail page rewriting are implemented. The backend staging copy being 0 indicates that batch IO uses DMA loans. **Not equivalent to full-link zero-copy** request buffering to page-level replication, unpacking of read payloads, and kernel-level TCP replication still occur.

### Follow-up experiments

1. Retain the network CRC. First add explicit-context sampling for ClientCore queueing, batch selection and sender-side CRC to cover the current gaps. Then measure computing a CRC per fragment and combining the values at batching time. This could reduce the serial scan on the ClientCore owner. Measure cost before moving work to application threads.
2. Time page copies, filling and page CRC separately to evaluate page layout and receive-buffer reuse. The current header and payload arrangement still requires copying. Measure the bytes copied when evaluating a zero-copy change.
3. Repeat the A/B runs on real NVMe and a physical network under a sustained mixed-size workload. Measure concurrent Read throughput, CPU and NUMA placement, polling fairness and the overhead of the default 30-second reporting period. The hardening plan also covers recovery, the journal, blocked logging and disk-space health.

### Correctness and integration checks

Debug mode has a clean coverage of 42/42. Release mode has 39/39. For Photon/SPDK, the minimum build with disabled features has 10/10 coverage. The production source file line coverage is 4804/5076, which equals **94.64%**. Function coverage is 96.7%, and branch coverage is 57.4%. All real Prometheus push/query/pull operations, as well as client module boundary verifications, have passed. Real-time DMA exhaustion and a 20 ms latency verification have been completed for receive/send, DMA, SPDK callback/resume, and writer wait operations. The maximum allowed escape tags, combined with the large value in OpenMetrics, amount to 197019 bytes, which is below 256 KiB. The additional file backend smoke test is enabled for 1 second during read/write operations, and actual cycle summaries and hierarchical logs are generated. This single smoke test should not be considered as a performance A/B test. For more details, see [Unit-test evidence](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/ut/results/2026-11-17-io-layers/README.md).
