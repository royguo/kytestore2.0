# Client timing, queue monitoring and latency

Archived on 2026-11-17. The daily report lists the revisions, storage media and raw measurements for each run. [Daily benchmark record](README.md)

2026-11-17. This time, ClientCore will be added based on the existing server layer-by-layer structure. The default sampling rate remains 1/64. For timing fields and APIs, see [Client Library](../../discussion/client-library.md#client-observability-api). For queue definitions, see [ChunkServer metrics](../../discussion/chunkserver-metrics.md#queue-monitoring). The original CSV files, logs, commands, and complete product SHA-256 hashes can be found in [Evidence from this run](../../../tests/benchmarks/results/2026-11-17-client-metrics/README.md).

## Findings and usage

- The default sampling is relative to only counting, with the median throughput changing by -0.7% to +5.5% in six read-write scenarios, and the P99 variation ranging from -7.2% to +1.7%. Occasional faster results in positive or negative directions and for full sampling indicate that short-term noise cannot be ignored, and positive values should not be considered as optimization gains.
- Compared to the previous complete product, the default configuration has a throughput change of -3.9% to +1.6%. The P99 times for the three write scenarios have increased by approximately 4.5%, 6.0%, and 4.9% respectively. There is a cost associated with observation, and it cannot be claimed that there is "zero delay impact." The P99 time for single chunk aggregation write has decreased from 2.294 ms to 2.398 ms, with a full sample time of 2.654 ms (a relative increase of +15.7% compared to before the change). The 1/64 default setting is retained, and the full sample time is used for short-term diagnostics. If less timing overhead is required, this setting can be set to 0, while the queue and full count settings remain.
- The new metric will primarily be measured for ClientCore: when 32 callers use 2 channels, the average time for cross-Chunk writes accounts for 86% to 92% of the ClientCore request times in the queue. The aggregation takes only about 0.5 to 1.2 microseconds per group. It is necessary to judge based on the queue depth, oldest age, channel occupancy, and latency time. Do not directly consider API P99 as a measure of storage latency.
- The aggregation write with Chunk still has only one writer. This observation indicates 1 active channel and a peak queue of 28-32 requests. However, the peak values of server-side writer_wait/ DMA wait are both 0. This is due to the established client-side serial aggregation semantics, not server-side write lock congestion.
- This round only involves SPDK malloc + loopback. It does not represent real NVMe, network, or long-term continuous reporting and acceptance. NVMe SQ/CQ, kernel backlog, Photon runnable, journal/checkpoint helper queues are still not subdivided, and it cannot be claimed that all queues have been covered.

## Comparison method

Four complete benchmark sets and corresponding Client `.so` files: before refers to the server-side layered version before this round began. Counters/default/all sets the client sampling to 0/64/1. All three sets are from the same current binary. The server-side sampling for all groups is fixed at 64, with the same CRC, 1 MiB collaboration granularity, 2 channels, 64 fragment upper limit, and 4 MiB aggregate target. No modifications were made to wire, disk format, ACK, or Read/Append semantics, and network CRC was not disabled.

Each workload had one warm-up and five measured runs in rotating order. Processes ran sequentially, with no concurrent build or UT. The owner was pinned to CPU 0. ClientCore and 32 caller threads used CPUs 1–31. Each run wrote and read 256 MiB each, using 32 × 128 operations at 64 KiB or 32 × 8 at 1 MiB. Each process started with a fresh device and a volatile lifecycle. These runs measured no durability guarantees. Every Read checked content. Automatically assigned offsets were checked for gaps and overlaps. The measured samples recorded 0 Busy retries and DMA waits.

The following table shows the median values for five rounds, with percentages being the ratios of the medians. In the 1 MiB scenario, there are only 256 requests per round, and the P99 value is susceptible to a few slow requests. The complete P50/P99 values, values per round, CPU, and RSS (including simulated devices) are provided in CSV format. These are not online SLA or overhead limits. The background reporter is not enabled, and the table measures the timing/queue statistics for the hot path. The overhead for periodic logging/reporting needs to be measured separately.

## Throughput (MiB/s)

| Scenario / operation | Before the change | Counters only | Default 1/64 | Full instrumentation | Default versus before the change |
|---|---:|---:|---:|---:|---:|
| Aggregated 64 KiB writes to one Chunk | 1538.0 | 1472.5 | 1495.1 | 1421.3 | -2.8% |
| Aggregated 64 KiB reads from one Chunk | 1818.0 | 1823.7 | 1836.5 | 1811.0 | +1.0% |
| 64 KiB writes across 32 Chunks | 1752.4 | 1695.5 | 1683.8 | 1731.9 | -3.9% |
| 64 KiB reads across 32 Chunks | 1978.7 | 1838.9 | 1940.3 | 1923.7 | -1.9% |
| 1 MiB writes across 32 Chunks | 2524.3 | 2437.3 | 2484.2 | 2537.1 | -1.6% |
| 1 MiB reads across 32 Chunks | 2484.1 | 2525.7 | 2524.5 | 2571.8 | +1.6% |

## SDK API P99

| Scenario / operation | P99 before the change | Counters-only P99 | Default P99 | Full instrumentation P99 | Default versus before the change |
|---|---:|---:|---:|---:|---:|
| Aggregated 64 KiB writes to one Chunk | 2.294 ms | 2.391 ms | 2.398 ms | 2.654 ms | +4.5% |
| Aggregated 64 KiB reads from one Chunk | 1.405 ms | 1.377 ms | 1.401 ms | 1.442 ms | -0.3% |
| 64 KiB writes across 32 Chunks | 1.482 ms | 1.547 ms | 1.571 ms | 1.479 ms | +6.0% |
| 64 KiB reads across 32 Chunks | 1.352 ms | 1.423 ms | 1.321 ms | 1.420 ms | -2.3% |
| 1 MiB writes across 32 Chunks | 11.723 ms | 12.970 ms | 12.299 ms | 12.629 ms | +4.9% |
| 1 MiB reads across 32 Chunks | 15.637 ms | 13.482 ms | 13.145 ms | 13.508 ms | -15.9% |

API P99 captures the precise timing of all user calls. Hierarchical histograms only provide approximate distributions for fixed buckets and cannot be substituted for each other.

## What the new timings show about writes

The following will combine the results of five rounds of full sampling and calculate the average, in units of us. The original requests and the aggregated results are counted separately; **These intervals overlap and cannot be added directly**

| Scenario | total per request | queue_wait per request | execute per request | caller_resume per request | select per batch | request_crc per batch | CRC work alone per batch | response_wait per batch |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Aggregation of single Chunk of 64 KiB | 1382.1 | 508.5 | 724.4 | 121.5 | 1.22 | 129.2 | 127.4 | 370.2 |
| 32 Chunk 64 KiB | 1105.6 | 947.6 | 69.2 | 84.8 | 0.50 | 7.79 | 7.54 | 47.5 |
| 32 Chunk 1 MiB | 11096.8 | 10207.1 | 774.9 | 114.4 | 0.94 | 73.9 | 71.8 | 590.2 |

In the aggregation scenario, 4096 requests are distributed into 261 to 269 groups, with an average of approximately 15.45 requests per group. The shared CRC is recorded only once. On the sending side, the processing of pure CRC work every 256 MiB takes an average of approximately 33.8 ms, while the total CRC phase takes approximately 34.3 ms, with a difference of approximately 0.5 ms. This supports the previous judgment that "the cost of CRC scanning is significantly lower than that of collaboration," but it still does not accurately reflect the historical reduction of -16.2%. `response_wait` includes server reception, CRC processing, ChunkFS/IO, response generation, and scheduling, and does not solely represent network RTT or raw device latency.

During the writing phase, the peak IO pending values are 1 / 1 / 2 in sequence. Both DMA wait and server writer wait are 0. For reading, a maximum of 2 channels are used simultaneously, and the peak IO for applying data is 2. This does not fully drive the hardware's deep queue, so it cannot be claimed that concurrent reading has reached the device's limit. The next step is to independently evaluate the number of channels and the combination of fragment CRCs. The same chunk should not rely solely on increasing the number of channels to break the single writer's contract.

## Verification and remaining limits

- Debug 43/43, Release 40/40, Minimum build 10/10. Independent C/C++17 consumer after installation 1/1, 20 C export symbols and client dependency boundaries passed.
- Clean count, only running UT: Production line coverage rate 5065/5344 = **94.78%**, functions 96.9%, branches 57.8%. The 90% threshold refers to the line coverage rate.
- Blockage/Fault testing covers client queueing, aggregation counting, sampling shutdown, request/byte rejection, OOM for read allocation, queue timeout, cleanup after shutdown. Phase injection distinguishes between execute/CRC/send. Observable and zeroed out are the real DMA pool exhaustion, SPDK poll/resume delay, server-side writer wait, and end-of-page reader blocking.
- Real Prometheus verifies Remote Write, server-side and SDK OpenMetrics capture/PromQL. Remote Write 503/429/4xx, backlog limit, TLS, encoding OOM continue to pass.
- The text for the server-side maximum tag/maximum count fixture is 211461 bytes, maintaining a upper bound of 256 KiB. The SDK text has a fixed upper bound of 128 KiB.
- The current value/oldest age of the queue is reflected in the snapshot at that time. The peak represents the peak value during the lifecycle and should not be considered as a single window peak. The number of samples across requests, groups, or periods does not need to be equal.

[Test evidence](../../../tests/ut/results/2026-11-17-client-metrics/README.md).
