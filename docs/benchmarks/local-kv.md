# LocalKV index and storage

Historical local index microbenchmarks and the corresponding file I/O baseline. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| LocalKV 20d248ad and captured source fingerprint | [Initial LocalKV concurrency benchmarks](#localkv-benchmark) | 2026-11-16 |

<a id="localkv-benchmark"></a>

## LocalKV 20d248ad and captured source fingerprint · Initial LocalKV concurrency benchmarks

Measured on 2026-11-16.

Archived on 2026-11-16. Tested builds, media and raw measurements are identified in the [build record](chunkserver-io.md#localkv-and-file-provenance)

### Scope and reproduction

The benchmark examines two questions.

1. **In-memory index**: Comparing the overhead incurred during fixed-workset random Get/Put operations in `MemoryLocalKV` with the equivalent `std::map` baseline.
2. **Production SDK path**: Multiple Photon SDK connections go through TCP loopback → Server → ChunkStore → O_DIRECT/native AIO file reading and writing, determining the amount of concurrent IO capabilities under the same owner.

```sh
cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release \
  -DKYTE_ENABLE_PHOTON=ON -DPHOTON_ROOT=/path/to/photon-build \
  -DLIBAIO_LIBRARY=/path/to/libaio.a
cmake --build build-bench --target kyte_localkv_bench kyte_photon_kv_bench -j2
tests/experiments/archive/run-localkv-bench.sh build-bench results
python3 tests/benchmarks/summarize.py results
```

`REPEATS` defaults to 3. `OPS_PER_CONNECTION` defaults to 1000. Each test case uses a separate process and a new test directory. The script only cleans the data directories created by mktemp. CSV files and environment files are retained.

### Workloads

- Memory test: 100,000 to 1,000,000 records. Fixed random seed; 2,000,000 iterations, with 1 Get operation per iteration, and an additional 1 Put operation for even-numbered iterations. **iterations/s is neither RPC QPS nor a single Get/s** The filling process is not counted in the total time, and the checksum ensures that optimized operations are not performed and baseline consistency is verified. The std::map baseline retains the old directory structure, but not the entire old Server binary.
- RPC used 1 / 8 / 32 connections with 1000 requests per connection and 4096 B of user payload per request. Each connection had one request in flight. Concurrency came from separate connections.
- `append/read/mixed`: Each connection has its own Chunk. Mixed mode involves strict alternating read and write operations, with a 50:50 ratio. A known 4096 B prefix is written in advance, and the read operation involves verifying the fixed prefix byte by byte. This does not involve random reads from a large dataset. The file continues to grow through append operations.
- In the pure read scenario, each Chunk initially contains only 4096 B. Therefore, the second page only has 6 B of valid user data, and the tail LRU is already hot. Fixed-prefix reads usually involve one disk page plus a cache tail page. In the mixed scenario, as the data is added, the same prefix typically falls on two complete disk pages. Therefore, the original QPS of different workloads cannot be directly compared to the same physical IO workload.
- `hot-read/hot-append`: All connections access the same Chunk. Hot-append intentionally simulates client contention for the same expected_offset, without automatic retries. Conflicts are recorded in a separate column, and **Excluded from successful throughput** Currently, both read and write operations for the same Chunk are serial.
- The final verification confirms that ChunkState.length matches the cumulative length of successfully appended data. A sampling of the trace verifies the owner TID.
- Success latency includes SDK RPC and disk path. The p50/p99/p999 of successful cases do not include conflicting requests. Errors include unexpected results, data comparison failures, and status verification failures.
- The CPU is a window for the increment of process user+system time; 100% represents a single core. It includes SDK, Server, CRC, verification, and coroutine scheduling, and is not purely a KV CPU.
- RSS represents the peak value of the process lifecycle, including pre-filling, connection establishment, latency samples, and result organization. It cannot be interpreted as a KV exclusive resident memory.
- Take the median value from three runs. The latency statistics are the medians of the respective percentiles, not the combined histogram. The p999 for 1000 samples is very unstable and is not used for SLA judgment.

### Snapshot interference

8 connections with 50:50 mixed read/write operations, additional 100,000 **Synthetic directory entries** added (no corresponding Chunk files created). Comparison between with and without checkpointing. After each dump cycle, wait for 100ms before starting the next cycle. Snapshots are not completed every 100ms. This high-frequency setting is for stress testing, not a default production recommendation. CSV records have been published to verify that the process is indeed executed quickly.

Snapshot replication is performed by the owner, and the background thread only writes immutable data. The statistical window includes its competition. Stopping snapshots and loading checks at the end occur after the timing window, but RSS may still contain these stages. The impact of normal default longer intervals still requires continuous testing.

### Environment and limitations

2026-11-16 dot Cloud Linux x86_64, CPU reported Intel Xeon Platinum 8573C. Actual quota/neighbor load unknown. The working directory uses an overlay filesystem, with the underlying medium unknown. Release `-O3 -DNDEBUG`. Photon epoll + Linux native AIO, O_DIRECT. No use of SPDK, RDMA, real remote network, EC, persistent ACK, or resumed writing. [Build versions and parent commit](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-16/environment.txt)

The SDK and Server operate within the same process and under the same owner, communicating via real sockets. This facilitates verifying owner-confinement and coroutine interleaving. However, it involves the client's CPU, and it cannot represent the upper limit of independent client-server deployments. O_DIRECT bypassing the client's file page cache does not mean that the underlying device/host cache has been cleared. There is no CPU pinning. Currently, CRC32C is implemented bitwise. The performance results should not be regarded as the ultimate limit after hardware CRC optimization.

In this benchmark, a 4096 B page is used to store 4090 B of user data. A 4096 B request may involve multiple physical pages, and writing data may also involve reading old tail pages. The test only reports effective byte throughput and does not mix it with disk bandwidth.

### Result

The final quiet interval ran from approximately 10:27:50 to 10:29:58 UTC, with other builds and stress tests paused. Results are the median of 3 runs per configuration. The 63 raw CSVs include 51 RPC cases, totaling **663,000 attempts, 549,000 successes, 114,000 expected offset conflicts and 0 unexpected errors**. These preliminary measurements describe this host and workload.

#### In-memory index

| Record count | std::map iterations/s | New LocalKV iterations/s | Speedup | Peak RSS for map / KV |
|---|---:|---:|---:|---:|
| 100,000 | 1.79M | 27.59M | 15.4× | 7.63 / 9.21 MiB |
| 1,000,000 | 1.06M | 12.92M | 12.2× | 62.50 / 75.91 MiB |

Random access with hash directories significantly reduces query overhead, but this comes at the cost of higher memory usage. This table is only applicable to memory directories that are already filled. It does not represent a direct improvement of 12–15 times, nor does it include the time required for expansion/creation of directories.

#### SDK to TCP to file I/O on separate Chunks

| Operation | Connection count | Successful ops/s | p50 / p99 (µs) | CPU (one core = 100%) |
|---|---:|---:|---:|---:|
| Read | 1 | 5,861 | 148 / 517 | 54.0% |
| Read | 8 | 12,514 | 557 / 1,483 | 84.2% |
| Read | 32 | 14,673 | 2,018 / 4,602 | 98.3% |
| Append | 1 | 3,171 | 265 / 841 | 48.0% |
| Append | 8 | 3,845 | 1,894 / 4,732 | 65.1% |
| Append | 32 | 3,987 | 7,627 / 15,516 | 65.7% |
| 50:50 reads and writes | 1 | 2,934 | 320 / 819 | 41.9% |
| 50:50 reads and writes | 8 | 4,841 | 1,588 / 4,220 | 72.6% |
| 50:50 reads and writes | 32 | 4,979 | 6,103 / 12,874 | 75.5% |

Multiple connections can provide IO concurrency for different Chunks. However, the benefits of increasing the number of connections from 8 to 32 begin to plateau, and latency significantly increases. In read scenarios, the CPU usage is close to one core. Additional and mixed operations still require consideration of CPU, physical IO amplification, scheduling, and disk waiting. The current results **It cannot be proven that any factor is the sole bottleneck**.

#### Hotspot on a single Chunk

| Operation | Connection count | Successful ops/s | Successes / conflicts per run |
|---|---:|---:|---:|
| Read | 8 | 5,960 | 8,000 / 0 |
| Read | 32 | 5,833 | 32,000 / 0 |
| Append | 8 | 2,477 | 1,000 / 7,000 |
| Append | 32 | 1,300 | 1,000 / 31,000 |

Reading with Chunk is limited by serialization, and its performance does not improve with the increase in the number of connections. The design semantics of hot spot appending determine that conflicts must be returned, and more connections only increase contention. This is not a failure in hash directory lookup, and conflicting responses cannot be counted as write throughput.

#### Snapshots on and off with 100k additional directory entries

| Configuration | Successful ops/s | p99 (µs) | CPU | Peak RSS |
|---|---:|---:|---:|---:|
| Off | 4,727 | 4,694 | 71.0% | 11.42 MiB |
| Frequent snapshots under load | 4,574 | 5,688 | 104.6% | 17.32 MiB |

The median throughput has decreased by approximately 3.2%, while the p99 value has increased by about 21.2%. The CPU usage has increased by approximately 33.6 percentage points. The CPU usage exceeding 100% is due to the fact that additional snapshot-related OS workers are also counted in the process statistics. In all three rounds, 2 generations of snapshots were released. The StopPeriodic mechanism waits for the ongoing dump operations to complete. Therefore, this “generation” number only represents the final stage of the process. It does not necessarily indicate that all operations were completed within the specified time window.

These are short-term, high-frequency pressure results, and cannot be extrapolated to the fixed loss of the default 60-second cycle. The snapshot saving/retention process will also verify old snapshots, which may result in read IO. Further evaluation is required for larger directories and ongoing operations.

#### Interpreting thread counts

CSV also records the voluntary/voluntary OS context-switch increments of `getrusage(RUSAGE_SELF)`. These do not represent the number of context switches by Photon Fiber, nor the number of requests for cross-owner migration. Kernel waits, preemption, and background workers may all contribute to these counts. The OS TIDs checked in the bounded trace are valid, but they only cover sampled paths and do not prove that every kernel CQ harvest has been tracked. The verification of dedicated CQ ownership should be run independently of performance testing.

Profile the data path and measure I/O amplification next. The memory lookup already handles tens of millions of iterations per second. The difference in scale suggests this priority, which still needs profiling.

#### Profiling availability

The current cloud environment does not have `perf` installed. Directly executing `perf_event_open` to retrieve the CPU-clock event results yields `errno=13 Permission denied`. Running `strace -c true` returns `PTRACE_TRACEME: Operation not permitted`. Therefore, it is not possible to obtain a perf flame graph or syscall trace. No security restrictions were bypassed. Subsequent tests using user-space segmentation timing/counting and independent CQ thread attribution will provide additional evidence. The original detection results are stored in the result directory.

The CRC optimization for control variables has been completed. See [CRC A/B in the same measurement window](checksums.md#crc-performance). The above table serves as a record from the pre-optimization phase and should not be considered as the latest performance values.
