# ChunkServer instrumentation and aggregated-write performance

Archived on 2026-11-17. The daily report lists the revisions, storage media and raw measurements for each run. [Daily benchmark record](README.md)

2026-11-17, the own code was executed on the uncommitted workspace based on `aff76b80c418c635d5ebea9f741352868b374512`. This round of operations included Append/Read hierarchical statistics, default request sampling 1/64, resource/copy counts, standard exports, and periodic summary logs. [Semantics and configuration](../../discussion/chunkserver-metrics.md#instrumenting-append-and-read-by-layer); [Raw results and runtime SHA](../../../tests/benchmarks/results/2026-11-17-io-layers/README.md).

## Findings

1. History **-16.2%** comes from the full comparison of the old and new links after the entire RPC CRC transformation. This is not a benchmark for the pure CRC algorithm. The SHA values of the two sets of complete binaries and Client `.so` are consistent with historical records. The five rounds of interleaved testing resulted in a **-2.1%**, which did not stabilize the -16.2% reduction. Historical results should be retained, but this range should not be considered a stable and reproducible version of the rollback.
2. Experimental confirmation of control variables for the current version: **Network payload CRC scanning and its impact on the serial critical path of individual Chunks is a significant cost** Additionally, the network body CRC at both the Client/Server ends is omitted. The aggregated write throughput increases by 34.1%, and the write time for entire 256 MiB segments is reduced by approximately 44 ms, while the process CPU time is reduced by about 32 ms. The experiment retains the fast disk page CRC. This explains why adding network protection may slow down single Chunk aggregated writes. It does not accurately reflect the historical reduction of -16.2%.
3. In this scenario, the main bottlenecks are: DMA pool exhaustion, write locks on the same Chunk server, read operations for the last page written to disk, and recovery of the completion coroutine. The specific issues include: DMA waiting, tail miss, and backend staging copies being 0. The cumulative wait time for write locks is only a few milliseconds.
4. The scale-out of the collaboration granularity from 1 MiB to 64 MiB results in a increase of only +1.9%. This is far less than the change caused by eliminating network CRC, and it may also affect the fairness of small IO operations. Therefore, the 1 MiB granularity used in production is retained. There are no switches to turn off CRC, old protocols, or large-granularity scheduling in production.

## Scope of the experiment

- It refers to **SPDK malloc bdev, loopback TCP, volatile benchmark lifecycle**. Not the performance of physical NVMe, cross-machine networking, durability in case of power loss, or a fully standalone Host.
- Owner is fixed at CPU 0. ClientCore and 32 call threads use the remaining allowed CPUs 1–31. Processes are executed serially, and no construction or UT operations are performed simultaneously during measurement. Each group undergoes one round of preheating followed by five rounds of cyclic permutation.
- The historical fixture allows writing/read of 64 MiB per operation. The current sampling and isolation experiments have been extended to 256 MiB per operation.**Absolute throughput is not compared across fixtures** Each operation involves a new process and new device, and still includes the cost of cold cache and initial bounded tracing filling.
- Every Read verified the payload. Aggregated writes verified that assigned offsets neither overlapped nor left gaps. Only a confirmed Busy was retried, and the wait counted toward latency. The measured SPDK runs below recorded 0 Busy responses and DMA waits.
- Timed sampling retains full counts; "off" does not mean "all monitoring with zero overhead". The reporter helper is not enabled by default. Therefore, this set of data measures the cost of instrumentation on the hot path, and does not replace slow log devices, remote receiving endpoints, or the continuous stress acceptance reported every 30 seconds.
- CPU represents the CPU seconds of the entire process. RSS is at a high level, including simulated devices. SDK P99 comes from all API calls, which is different from the approximate P99 in the hierarchical histogram. This is just a local five-round observation, not the online SLA or the upper limit of noise-free overhead.

## Sampling cost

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

## Reproducing the earlier regression

Only replaying the historical binary data that match SHA, without adding compatible code for the current protocol.

| End-to-end revision | Historical median of three runs | Median of these five runs | Scope of this run | Median SDK P99 in this run |
|---|---:|---:|---:|---:|
| Before the RPC CRC change | 1549.0 | 1459.9 | 1366.7–1503.2 | 2.379 ms |
| After the RPC CRC change | 1298.2 | 1428.8 | 1346.1–1480.9 | 2.537 ms |

The historical load was only 64 MiB per time point, with the write phase taking about a few dozen milliseconds. The test ranges for the two versions overlapped. The new data indicates that the **The size of the regression varied**. There is no evidence that the difference can be attributed solely to a certain scheduling function or monitoring code. Hierarchical monitoring was introduced after the historical degradation, and it cannot have been a cause of that degradation as well.

## Controlled comparisons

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

## Follow-up experiments

1. Retain the network CRC. First add explicit-context sampling for ClientCore queueing, batch selection and sender-side CRC to cover the current gaps. Then measure computing a CRC per fragment and combining the values at batching time. This could reduce the serial scan on the ClientCore owner. Measure cost before moving work to application threads.
2. Time page copies, filling and page CRC separately to evaluate page layout and receive-buffer reuse. The current header and payload arrangement still requires copying. Measure the bytes copied when evaluating a zero-copy change.
3. Repeat the A/B runs on real NVMe and a physical network under a sustained mixed-size workload. Measure concurrent Read throughput, CPU and NUMA placement, polling fairness and the overhead of the default 30-second reporting period. The hardening plan also covers recovery, the journal, blocked logging and disk-space health.

## Correctness and integration checks

Debug mode has a clean coverage of 42/42. Release mode has 39/39. For Photon/SPDK, the minimum build with disabled features has 10/10 coverage. The production source file line coverage is 4804/5076, which equals **94.64%**. Function coverage is 96.7%, and branch coverage is 57.4%. All real Prometheus push/query/pull operations, as well as client module boundary verifications, have passed. Real-time DMA exhaustion and a 20 ms latency verification have been completed for receive/send, DMA, SPDK callback/resume, and writer wait operations. The maximum allowed escape tags, combined with the large value in OpenMetrics, amount to 197019 bytes, which is below 256 KiB. The additional file backend smoke test is enabled for 1 second during read/write operations, and actual cycle summaries and hierarchical logs are generated. This single smoke test should not be considered as a performance A/B test. For more details, see [Unit-test evidence](../../../tests/ut/results/2026-11-17-io-layers/README.md).
