# Checksum performance

Isolated CRC kernels and RPC integrity overhead. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| 424c7c6 and ae50061 | [ISA-L CRC32C for page and wire checks](#fio-page-crc) | 2026-12-03 |
| aff76b80 working trees, wire v3 | [RPC CRC32C and large I/O verification](#rpc-crc-performance) | 2026-11-17 |
| Binaries b27eebbcf726 and 07bc05a9e2d6 | [CRC optimization: isolated A/B tests on the same host](#crc-performance) | 2026-11-16 |

<a id="fio-page-crc"></a>

## CRC32C in the fio data path

On December 3, 2026, two Clang 16/libc++ Release builds ran on one pinned Xeon Platinum 8582C vCPU. Each call consumed the CRC returned by its predecessor. Six alternating trials used the same unaligned bytes and seed for both revisions. The rotating case advanced by one cache-line-rounded input through 64 MiB. The repeated case read the same address. Each pair produced identical CRCs. [Per-round measurements](samples/fio-paths/crc32c.csv)

| Input | Repeated buffer, SSE4.2 → ISA-L (GiB/s) | Rotating 64 MiB, SSE4.2 → ISA-L (GiB/s) |
|---|---:|---:|
| 256 bytes | 6.97 → 21.33 | 6.93 → 17.60 |
| 4,092 bytes, the checksummed portion of a data page | 17.93 → 75.82 | 16.80 → 26.39 |
| 64 KiB | 20.20 → 68.11 | 17.13 → 24.84 |
| 512 KiB | 20.41 → 67.86 | 17.10 → 24.85 |

The production dispatcher selects ISA-L starting at 256 bytes when the build and CPU support it. The lower-size path handles the 32-byte address context, RPC headers and short payloads. Verification included the Castagnoli test vectors, arbitrary incremental seeds, unaligned inputs, the portable and SSE-only builds, and a single zero-filled input of 2 GiB + 15 bytes across ISA-L's signed length boundary. See the [Chunk fio measurements](chunkserver-io.md#fio-spdk-aio) for the device-limited result.

<a id="rpc-crc-performance"></a>

## aff76b80 working trees, wire v3 · RPC CRC32C and large I/O verification

Measured on 2026-11-17.

Archived on 2026-11-17. Tested builds, media and raw measurements are identified in the [build record](chunkserver-io.md#client-and-crc-provenance)

On 2026-11-17, three sequential comparison rounds ran on the same host using uncommitted project changes. The archive records the raw logs, CSVs and binary SHA256 values. The old path used the preserved executable and Client `.so`. The new server supported only wire v3. The comparison used the old binary to exercise the previous protocol. The temporary baseline directory also retained the original CRC source. [Artifacts and provenance](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-rpc-crc/provenance.json)

### CRC microbenchmark

The first fixed CPU allowance is 4 KiB / 1 MiB / 16 MiB / 64 MiB. For each round, a total of 512 MiB is scanned per case. The scanning is performed in an alternating before/after order. Each time an input byte is changed, the checksum is updated. All identical input values have consistent checksums. This implementation combines the old accumulator with SSE4.2 and the new accumulator with + GF(2), without changing the polynomial or disk format.

| Data length | Old median throughput (MiB/s) | New median throughput (MiB/s) | Ratio |
|---|---:|---:|---:|
| 4 KiB | 6037.8 | 20394.2 | 3.38× |
| 1 MiB | 5651.1 | 20813.4 | 3.68× |
| 16 MiB | 5606.1 | 15860.0 | 2.83× |
| 64 MiB | 5572.2 | 15451.7 | 2.77× |

64 MiB, approximately 4.14 ms per CRC operation. This is a micro benchmark and cannot replace network or disk throughput. Portable/hardware distribution uses independent reference vectors, random seeds, offset addresses, 768/3072 byte parallel boundaries, incremental splicing, and differential testing with 64 MiB data. The `-march=native` option was not enabled for the entire process.

### End-to-end path

The real SPDK malloc Blobstore, the server allocates one CPU, while the client/invocation threads use the remaining CPUs. Each read-back operation and automatic offset are verified. There are three rounds with 27 independent processes and 54 RPC results. This is the A/B comparison of the entire modification, including the addition of frame CRC, disk CRC acceleration, SDK allocation reuse, and changes in sending and receiving collaboration. It is not possible to attribute all changes to the CRC algorithm. The unit is MiB/s, and the median value of the three rounds is taken.

| Scenario | Old | New | Change |
|---|---:|---:|---:|
| 32 Chunk / 64 KiB append | 1347.5 | 1564.7 | +16.1% |
| 32 Chunk / 64 KiB read | 1602.1 | 1911.4 | +19.3% |
| 32 Chunk / 1 MiB append | 1711.0 | 1950.9 | +14.0% |
| 32 Chunk / 1 MiB read | 1712.3 | 2123.5 | +24.0% |
| Automatic aggregation and append for single Chunk / 64 KiB | 1549.0 | 1298.2 | **-16.2%** |
| Read for single Chunk / 64 KiB | 1586.7 | 1730.7 | +9.1% |

The rollback of single chunk aggregation writing must be retained: adding full-frame processing and scheduling will incur costs, and their contributions are not isolated this time. It cannot be claimed that the improvement in multiple chunks will improve all workloads.

New large request tests for the new version: 4 MiB (8 call threads) append/read 1202.0/1870.6 MiB/s, 16 MiB (2 threads) 957.4/850.0, 64 MiB (1 thread) 778.1/610.7. These large request samples are small in number, and the number of call threads varies. They are used to confirm the link, but should not be used to derive the optimal IO size or P99 SLA.

Three additional mixed-load runs used two channels in one SDK, issuing 16 reads of 64 MiB alongside continuous 4 KiB reads. The runs completed 1641/1853/1961 small reads while the large reads were in progress. Small-read P99 was 2.570/2.538/2.613 ms. Median large-read latency was about 42 ms. All three final runs recorded 0 Busy retries. An initial run received a valid Busy response, preserved in `mixed-before-busy-backoff.log`. The harness subsequently retried only Busy and included its count and wait time in the results. It did not retry CRC, Unknown or I/O errors. The fixed latency-based admission feedback could still return Busy under large I/O. Accepting I/O above the soft limit remained subject to resource and admission limits.

### Copies and resource limits

- CRC is calculated based on incremental reception of segments, without concatenating payloads. Within a single owner, CPU resources are allocated for collaboration every approximately 1 MiB.
- SDK Read directly uses the final string after reservation. Reused space for repeated reads of the same size avoids secondary reception buffering and clearing.
- Server Append does not clear the reception buffer. Storage is not performed until network CRC is completed.
- The default size for in-transit budgets for both client/server is 256 MiB each. The billing amount is calculated as `2*length+8192`. Permanent budget exceeded and temporary busy conditions are handled separately.
- TCP kernel replication, page format encapsulation/decapsulation, C Read that requires failure to maintain the original buffer still retains replication.
- The results of malloc do not represent physical NVMe performance. Actual read and write tests with SPDK AIO show 16/64 MiB.

Reproduction

```sh
python3 tests/experiments/archive/run-rpc-crc-bench.py BEFORE_FULL_BINARY_DIR AFTER_BUILD OUTPUT
LD_LIBRARY_PATH=AFTER_BUILD:LIBAIO_LIB AFTER_BUILD/kyte_spdk_mixed_bench
```

The old baseline is a temporary artifact of `/tmp/kytestore-pre-rpc-crc`. The path and SHA are recorded in the provenance. It cannot be reconstructed using the current HEAD, as multiple rounds of implementation have not been committed yet.

### Follow-up profiling

History -16.2% of the five rounds of retesting, current control variable experiments, and hierarchical evidence have been added to [I/O stage timing and cost attribution](observability.md#io-layer-performance). The historical records are retained, and the samples from that time are not rewritten with subsequent results.

<a id="crc-performance"></a>

## Binaries b27eebbcf726 and 07bc05a9e2d6 · CRC optimization: isolated A/B tests on the same host

Measured on 2026-11-16.

Archived on 2026-11-16. Tested builds, media and raw measurements are identified in the [build record](chunkserver-io.md#localkv-and-file-provenance)

On 2026-11-16, we continued to use the data, protocols, and page format from the [Initial LocalKV benchmark](local-kv.md#localkv-benchmark) framework. All that changed was the implementation of the CRC algorithm, as well as the way snapshots were stored. **LocalKV is already new hash before optimization** This isn’t a comparison between the old std::map and the new directory structure.

### Test method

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

Both set of build directories should provide `kyte_localkv_bench` and `kyte_photon_kv_bench`. If the after directory also contains `kyte_localkv_portable_bench` compiled with `KYTE_CRC32C_FORCE_PORTABLE`, the scripts should also be measured. [Archived CRC comparison](https://github.com/royguo/kytestore2.0/tree/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-16-crc-ab)

### CRC CPU cost (median of three runs)

| Implementation | CRC for a single 4 KiB block | Throughput | Relative to bit-by-bit CRC |
|---|---:|---:|---:|
| Previous bit-by-bit implementation | 48.800 µs | 80.0 MiB/s | 1.0× |
| New SSE4.2 dispatch | 0.470 µs | 8,303.5 MiB/s | 103.7× |
| New portable table | 11.127 µs | 351.1 MiB/s | 4.4× |

This confirms that the old CRC requires significant CPU overhead, and there is no need to change the data format. The approximately 104 times improvement in the CRC microbenchmark will not directly translate into a 104 times increase in the entire request, as RPC, allocation, locking, disk submission/waiting, and copying still exist.

### End-to-end results on separate Chunks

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

### CPU attribution and thread boundaries

Since the user does not have the necessary permissions for perf/ptrace, it is not possible to generate a sampling flame graph. The result shows the CPU time spent by the process divided by the number of successful requests. This measurement does not include only Server CPU usage. It also includes factors related to the SDK and verification processes. The CRC-only measurement refers to measurements taken from direct sub-modules, while the end-to-end A/B comparison involves verification using control variables. It is not possible to obtain a complete segmented profile through this method.

| Test case | CPU per successful request (µs), before → after |
|---|---:|
| Read, 32 connections | 67.41 → 20.32 |
| Append, 8 connections | 158.58 → 45.05 |
| Mixed, 32 connections | 162.81 → 41.42 |

All bounded TID trace checks passed. The owner-thread audit traces actual submission, CQ harvesting and coroutine resumption. A nonzero OS context-switch count does not imply a Photon coroutine migrated to another OS thread. The CSV records this count, but it cannot isolate CRC cost or measure coroutine switches. [Owner-thread audit](storage-engines.md#photon-owner-audit)

### Contention and snapshots on the same Chunk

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

### Next steps

1. Measure the time taken for the IO submit system call and the waiting time after submission separately. Compare the growth of files during writing with the pre-allocated coverage. Confirm whether there is synchronization blocking within the owner.
2. Maintain the layout, attempt continuous page batch IO, reduce per-page submit/yield/reap.
3. According to the latest business constraints, a single Chunk is usually written to a single path. The next focus will be multiple reads for the same Chunk and one write with multiple reads. We will not continue to optimize multi-write competition. Hotspot conflict data will be retained only as historical boundary evidence.
4. Conduct longer-term testing with larger datasets and independent client processes on the final candidate. The current results are preliminary optimization evidence that can be replicated in this cloud environment, but they do not represent the upper limit of production performance.

Subsequently, the [Concurrent reads of one Chunk, A/B](chunkserver-io.md#concurrent-read-performance) was implemented using the single writer, multiple readers model. Both sides retained the CRC acceleration for this phase, and the benefits of both methods were not combined.
