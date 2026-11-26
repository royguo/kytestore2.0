# CRC optimization: isolated A/B tests on the same host

Archived on 2026-11-16. The daily report lists the revisions, storage media and raw measurements for each run. [Daily benchmark record](README.md)

On 2026-11-16, we continued to use the data, protocols, and page format from the [Initial LocalKV benchmark](localkv-benchmark.md) framework. All that changed was the implementation of the CRC algorithm, as well as the way snapshots were stored. **LocalKV is already new hash before optimization** This isn’t a comparison between the old std::map and the new directory structure.

## Test method

- Three rounds of testing with alternating AB/BA/AB. Other engineering threads are stopped during compilation/testing. The shared cloud host may still have uncontrollable noise.
- Retain the binary before optimization. After optimization, compile using the same GCC Release `-O3 -DNDEBUG`. The benchmark source files remain identical. The fingerprint and start and end times can be found in the result directory.
- CRC-only: Real API, 4096 B input, 200,000 operations. Each operation modifies one input byte and accumulates the checksum. It also tests the old version bit by bit, the new SSE4.2 runtime dispatch, and mandatory portable tables. The input is always in cache, so this is the CRC CPU throughput, not the storage bandwidth.
- RPC: 1/8/32 connections, 1,000 operations per connection, involving five types of workloads. Additionally, there are snapshots of test cases recorded in a 100k-sized synthetic directory. Issues related to tail buffer size, offset conflicts, RSS values, and percentile sample boundaries remain the same as those in the initial benchmark.
- The Chunk page format, CRC initial/final XOR convention, append semantics, and lock or IO batch size remain unchanged. The CPU supports detection, and only the single-function SSE4.2 path is selected. The `-march=native` flag is not added to the entire Kyte library.
- Total of 111 CSV files, among which 102 RPC runs: **1,326,000 attempts, 1,097,999 successes, 228,001 expected offset conflicts, 0 unexpected errors**. The cumulative checksums of the three CRC paths are all `523114047249855`.

Reproduction script

```sh
tests/experiments/archive/run-crc-ab-bench.sh BEFORE_BUILD AFTER_BUILD OUTPUT_DIR
python3 tests/benchmarks/summarize.py OUTPUT_DIR/before
python3 tests/benchmarks/summarize.py OUTPUT_DIR/after
```

Both set of build directories should provide `kyte_localkv_bench` and `kyte_photon_kv_bench`. If the after directory also contains `kyte_localkv_portable_bench` compiled with `KYTE_CRC32C_FORCE_PORTABLE`, the scripts should also be measured. The results are located in `tests/benchmarks/results/2026-11-16-crc-ab/`.

## CRC CPU cost (median of three runs)

| Implementation | CRC for a single 4 KiB block | Throughput | Relative to bit-by-bit CRC |
|---|---:|---:|---:|
| Previous bit-by-bit implementation | 48.800 µs | 80.0 MiB/s | 1.0× |
| New SSE4.2 dispatch | 0.470 µs | 8,303.5 MiB/s | 103.7× |
| New portable table | 11.127 µs | 351.1 MiB/s | 4.4× |

This confirms that the old CRC requires significant CPU overhead, and there is no need to change the data format. The approximately 104 times improvement in the CRC microbenchmark will not directly translate into a 104 times increase in the entire request, as RPC, allocation, locking, disk submission/waiting, and copying still exist.

## End-to-end results on separate Chunks

| Operation | Connections | Successful ops/s, before → after | Throughput ratio | P99 (µs), before → after | Process CPU %, before → after |
|---|---:|---:|---:|---:|---:|
| read | 1 | 5,821 → 8,031 | 1.38× | 458 → 487 | 50.7 → 25.8 |
| read | 8 | 11,362 → 28,277 | 2.49× | 2,022 → 968 | 79.8 → 61.4 |
| read | 32 | 14,228 → 42,446 | 2.98× | 5,296 → 2,314 | 95.9 → 88.8 |
| append | 1 | 3,261 → 4,238 | 1.30× | 890 → 1,097 | 49.9 → 28.7 |
| append | 8 | 4,021 → 7,637 | 1.90× | 4,793 → 3,082 | 63.8 → 34.3 |
| append | 32 | 3,727 → 7,502 | 2.01× | 18,833 → 10,361 | 62.8 → 37.1 |
| mixed | 1 | 2,915 → 3,811 | 1.31× | 1,099 → 788 | 42.7 → 28.4 |
| mixed | 8 | 4,337 → 10,361 | 2.39× | 5,194 → 2,667 | 70.0 → 44.0 |
| mixed | 32 | 4,723 → 11,492 | 2.43× | 14,843 → 8,012 | 74.3 → 46.3 |

Concurrent read, write and mixed workloads all improved. At 32 connections reads approached 3× baseline, writes about 2× and the mixed workload about 2.4×. These results support the old CRC routine as a significant reducible CPU cost. Write throughput at 32 connections was close to that at 8, showing that extra in-flight requests delivered little further benefit once that cost fell.

**Some metrics regressed** The p99 value for single connection read/append has worsened. The tail delay for 1000 samples is vulnerable to cloud disk fluctuations, and this cannot be interpreted as a definite improvement without longer running evidence. The p999 value is detailed in the CSV file, and no SLA commitments are made based on this.

## CPU attribution and thread boundaries

Since the user does not have the necessary permissions for perf/ptrace, it is not possible to generate a sampling flame graph. The result shows the CPU time spent by the process divided by the number of successful requests. This measurement does not include only Server CPU usage. It also includes factors related to the SDK and verification processes. The CRC-only measurement refers to measurements taken from direct sub-modules, while the end-to-end A/B comparison involves verification using control variables. It is not possible to obtain a complete segmented profile through this method.

| Test case | CPU per successful request (µs), before → after |
|---|---:|
| Read, 32 connections | 67.41 → 20.32 |
| Append, 8 connections | 158.58 → 45.05 |
| Mixed, 32 connections | 162.81 → 41.42 |

All bounded TID trace checks passed. The owner-thread audit traces actual submission, CQ harvesting and coroutine resumption. A nonzero OS context-switch count does not imply a Photon coroutine migrated to another OS thread. The CSV records this count, but it cannot isolate CRC cost or measure coroutine switches. [Owner-thread audit](photon-owner-audit.md)

## Contention and snapshots on the same Chunk

| Test case | Successful ops/s, before → after | P99 (µs), before → after |
|---|---:|---:|
| Hot reads, 8 connections | 4,962 → 7,316 | 3,916 → 3,325 |
| Hot reads, 32 connections | 5,145 → 7,977 | 11,292 → 8,640 |
| Hot-append, 8 connections | 2,700 → 3,564 | 1,156 → 1,045 |
| Hot-append, 32 connections | 1,338 → 1,183 | 2,798 → 3,615 |

The throughput of successful connections to hot-append decreased by approximately 11.6% after 32 connections. The median number of successful attempts per round was still only 1,000, with 31,000 conflicts. CRC does not solve problems such as request contention, conflict amplification, and lock queue issues. This scenario warrants independent scheduling/backpressure optimization and should not be overlooked in overall performance evaluation.

Optimized 100k directory snapshot pressure:

| Configuration | Successful ops/s | p99 µs | CPU% |
|---|---:|---:|---:|
| Off | 10,052 | 2,286 | 40.8 |
| 100 ms after each round | 9,089 | 2,615 | 49.8 |

It is noted that this snapshot generation still causes a decrease in throughput of approximately 9.6%, and an increase in the p99 value by approximately 14.4%. The process of batch-by-batch handshake, serialization, file writing/synchronization, and verification of old snapshots still incurs costs. However, comparing the old CRC values shows that the throughput is higher when snapshots are enabled, indicating that there is noise in the short-term cloud disk samples. Therefore, it cannot be said that snapshots can accelerate the foreground process. The snapshot generation number and the original CPU value are both retained. The "generation" may include the last round of operations completed by the "StopPeriodic" mechanism.

## Next steps

1. Measure the time taken for the IO submit system call and the waiting time after submission separately. Compare the growth of files during writing with the pre-allocated coverage. Confirm whether there is synchronization blocking within the owner.
2. Maintain the layout, attempt continuous page batch IO, reduce per-page submit/yield/reap.
3. According to the latest business constraints, a single Chunk is usually written to a single path. The next focus will be multiple reads for the same Chunk and one write with multiple reads. We will not continue to optimize multi-write competition. Hotspot conflict data will be retained only as historical boundary evidence.
4. Conduct longer-term testing with larger datasets and independent client processes on the final candidate. The current results are preliminary optimization evidence that can be replicated in this cloud environment, but they do not represent the upper limit of production performance.

Subsequently, the [Concurrent reads of one Chunk, A/B](concurrent-read-performance.md) was implemented using the single writer, multiple readers model. Both sides retained the CRC acceleration for this phase, and the benefits of both methods were not combined.
