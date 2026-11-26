# Latency breakdown for single-flight 4 KiB Append

On 2026-11-22 from 17:37 to 17:44 Beijing time, a C++ SDK process wrote to a separate ChunkServer over loopback TCP. For ordinary requests, GCC 12 with libstdc++ measured **475.2 µs** at P50 and **967.6 µs** at P99. Clang 16 with libc++ 16 measured **468.2 µs** and **934.8 µs**, respectively. On both builds, the longest stage ran from spdk blob write submission to its callback. Waking the synchronous SDK caller also contributed to tail latency. [Build fingerprints and results](../../../tests/benchmarks/results/2026-11-22-append-latency/summary.json)

## Workload and revisions

- The workspace was based on `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` and included uncommitted lifecycle, RPC, data-path and dual-standard-library changes. The production Release build used jemalloc and hardware CRC32C. Fault injection and coverage were disabled. It used Client ABI 7 and wire v15.
- Hardware and OS were an Intel Xeon Platinum 8582C KVM guest running Linux 5.15.120.bsk.3-amd64. The server owner used CPU 8 and clients used CPUs 9–11. SPDK v25.09 AIO used an ext4 file on `/data00`. The guest saw virtio `/dev/vdb`. The server image descriptor was checked for `O_DIRECT`. The owner polled for write completion. An ordinary Append returned without an additional per-request flush.
- One synchronous producer used one connection to a preallocated Writable Chunk. Batch size and request depth were both 1. Each run issued 3,072 sequential Appends of 4,096 B each. SDK timing excluded Create, GetInfo, input generation and data validation. The server ran its production journal and maintainer with a 60-second checkpoint interval and a 30-second metrics interval. No Chunk awaited repair.
- Each toolchain ran six ordinary and six diagnostic rounds. Ordinary runs sampled latency at the default 1/64 and disabled request tracing. Diagnostic runs sampled metrics for every call and forced a trace every 17 calls. All 73,728 Appends checked the returned offset and EOF. All 24 server instances passed a full readback after restart. Percentiles were computed over the pooled per-call samples from the independent processes. [Per-call SDK data](../../../tests/benchmarks/results/2026-11-22-append-latency/standalone-calls.csv.gz) · [Results by run](../../../tests/benchmarks/results/2026-11-22-append-latency/trials.csv)

## SDK round trip and server-side timing

| Normal runs, 18,432 operations per toolchain | Mean (µs) | P50 µs | P95 µs | P99 µs |
|---|---:|---:|---:|---:|
| GCC 12 + libstdc++ | 496.3 | 475.2 | 755.0 | 967.6 |
| Clang 16 + libc++ | 480.2 | 468.2 | 728.0 | 934.8 |

The following table shows 1,080 forced traces built with GNU. The start and end times of SDK calls and the `start_mono_us` of CS use the same monotonic clock on the same host. The four segments can be added together for a single request. The proportion is calculated by dividing the total time of each segment by the total end-to-end time. The percentiles are calculated independently for each segment.[Matched SDKs and CS Traces](../../../tests/benchmarks/results/2026-11-22-append-latency/standalone-traces.csv.gz)

| Non-overlapping intervals in the same request | Mean (µs) | Share | P50 µs | P95 µs | P99 µs |
|---|---:|---:|---:|---:|---:|
| SDK Enters Append → CS Receives First Batch of Request Headers | 39.4 | 7.7% | 21.5 | 65.1 | 365.6 |
| During the period from receiving the request header to preparing to respond, backend IO is deducted. | 7.9 | 1.5% | 8 | 10 | 21 |
| spdk blob Submission → Write → Owner Receives Completion Callback | 330.7 | 64.3% | 254 | 502 | 830 |
| CS Prepares to Print Trace and Send Response → SDK Returns | 136.2 | 26.5% | 167.3 | 246.5 | 326.4 |
| **Complete Append** | **514.2** | **100%** | **477.4** | **785.3** | **1,072.6** |

CS takes an average of 338.5 µs to receive a header and prepare to respond. The backend interval includes spdk blob, Linux AIO, file system, virtual block devices, and the time when the owner observes the completion of the callback. The last section includes synchronization logs, response sending, loopback delivery, Client receiving a receipt, and waking up the SDK caller. The regular group measured the user latency without forced logs.

**One request from the run.** In round 4, `trace_id=7001003` was at the diagnostic group’s end-to-end P50. Its four segments were **21.436 + 9 + 244 + 202.949 = 477.385 µs**. Client enqueue to selection took 12 µs, request CRC took 1 µs and send took 5 µs. Page assembly on CS took 1 µs. The submission-slot wait was 0 at microsecond resolution. The caller resumed **178 µs** after the Client completed the request. [Raw records from both ends](../../../tests/benchmarks/results/2026-11-22-append-latency/example.log)

| Subintervals included in the table above | Mean (µs) | P50 µs | P99 µs |
|---|---:|---:|---:|
| Client request enqueued → selected by dispatcher | 13.0 | 11 | 26 |
| Client calculates request CRC / sends request | 1.3 / 10.6 | 1 / 5 | 4 / 27 |
| CS receives request body / calculates request CRC | 1.7 / 0.5 | 2 / 0 | 4 / 2 |
| CS approves / waits for writers of the same Chunk | 0.1 / 0.1 | 0 / 0 | 1 / 1 |
| CS groups pages and page CRCs / obtains DMA | 0.8 / 0.3 | 1 / 0 | 2 / 1 |
| CS submits IO slots / resumes coroutines after IO callback | 0.2 / 0.9 | 0 / 1 | 1 / 2 |
| Client waits for response headers / receives and processes response bodies | 408.7 / 1.2 | 387 / 1 | 943 / 3 |
| Client marks completion → calls thread to resume | 72.9 | 12 | 273 |

The intervals of response headers from the client cover the server's IO operations. The CS packet reception process also calculates CRC. Operations less than one microsecond are recorded as 0 with microsecond precision. Among the 11 slowest transactions, 9 were caused by backend IO operations, while the other two mainly occurred outside the interval for server preparation to respond.[Phase-based distribution and P99 samples](../../../tests/benchmarks/results/2026-11-22-append-latency/summary.json)

## Why some SDK calls take about 200 µs

Additional three pairs of tests were conducted on the GNU build. All server-side request traces were disabled, and metrics for the client-side reading phase were measured. Among the 9,216 cases without kernel analysis, the P50 time from client marking to thread recovery was **12 µs**, the P95 time was **209 µs**, and the P99 time was **281 µs**. This issue also exists with the synchronized SDK path itself. [Call thread measurement results](../../../tests/benchmarks/results/2026-11-22-append-latency/scheduler.json)

Another 9,216 transactions were executed under Linux `perf` environment. Only the events `sched_waking`, `sched_wakeup`, and `sched_switch` related to SDK thread operations were collected. 9,204 transactions could be uniquely identified within the same batch of data. Among them, 2,735 transactions involved a client recovery time of at least 100 µs, with an average of **180.2 µs**. The average time for the kernel to wake up a thread until it becomes ready to execute is **170.2 µs**, while the time from when a thread becomes ready to be assigned to the CPU is **2.6 µs**. In 2,734 cases, the previous thread running before the new thread started was an idle guest thread. The focus was on verifying the costs associated with synchronization between threads and waking up idle vCPUs. It was also necessary to distinguish between host-level scheduling and physical CPU hibernation, which requires host-level monitoring. [Schedule samples one by one](../../../tests/benchmarks/results/2026-11-22-append-latency/scheduler-calls.csv.gz)

## Device comparison by physical write size

Each 4,096 B data page holds a 14 B header and 4,082 B of user payload. At the sequential offsets in this test, the 3,072 logical Appends per run included **3,063 writes of 8 KiB and 9 of 12 KiB**, totaling 25,202,688 B. The embedded benchmark counters confirmed the byte totals on both builds. Each run issued 3,072 RPCs and 3,072 spdk blob data submissions, with 0 tail-page reads or DMA waits. Lower layers can split a single blob submission at storage boundaries. [Storage counters with logging disabled](../../../tests/benchmarks/results/2026-11-22-append-latency/summary.json)

fio 3.33 performed six pairs of writes on the same mount point's pre-write files, using the same overlap offset, length, and QD1 replay method. The tests were conducted in alternating cycles of blocking waits and user-level polling. The fio results are based on the median value of each round. [fio pairing results](../../../tests/benchmarks/results/2026-11-22-append-latency/fio-completions.json)

| Completion mechanism | P50 µs | P99 µs |
|---|---:|---:|
| fio Linux AIO, blocking for completion | 462.8 | 741.4 |
| fio Linux AIO, user state polling for completion | 258.0 | 553.0 |
| CS default polling, spdk blob submission to callback | 254 | 830 |

The CS backend median value is close to the polling fio results, but there is still a gap in P99. Both use separate files and different software stacks, so this difference cannot be directly attributed to SPDK. The latency of the current workload in terms of admission, writer latency, DMA, and group pages is within microseconds. Continuing to reduce CRC or page replication will result in less improvement in latency for single-channel 4 KiB operations compared to improving the wake-up of synchronous call threads.

## Reproduction

Independent process driver, C++17 SDK measurement program, embedded benchmark list, and analysis program are all included in the reproduction package. The scheduling and fio packages also include the kernel event filtering method, pairing order, and original fio JSON.[Main test reproduction package](../../../tests/benchmarks/results/2026-11-22-append-latency/reproduction.tar.gz) · [Scheduling and fio reproduction package](../../../tests/benchmarks/results/2026-11-22-append-latency/diagnostic-reproduction.tar.gz)

After unpacking from the warehouse root directory, compile the drivers using two toolchains and run independent processes for comparison. Set `GNU_LIB` and `LLVM_LIB` to point to the installation library directories of their respective SDKs, and set `GNU_BUILD` and `LLVM_BUILD` to point to the build directories.

```sh
g++ -std=c++17 -O2 -I"$GNU_SDK/include" "$WORK/standalone-client.cc" \
  -L"$GNU_LIB" -Wl,-rpath,"$GNU_LIB" -lkytestore_client -o "$WORK/standalone-gnu"
clang++ -stdlib=libc++ -std=c++17 -O2 -I"$LLVM_SDK/include" "$WORK/standalone-client.cc" \
  -L"$LLVM_LIB" -Wl,-rpath,"$LLVM_LIB" -lkytestore_client -o "$WORK/standalone-llvm"
taskset -c 8-11 python3 "$WORK/standalone.py" "$WORK/process" "$GNU_BUILD" "$LLVM_BUILD" \
  "$WORK/standalone-gnu" "$WORK/standalone-llvm"
```

The embedded benchmark can directly print the stages at both ends of the same request. A single producer, in conjunction with `--client-sample-every 1`, will record the difference in Client metrics for that transaction. If you only want to observe the intermediate Append and Read operations in each round, you can replace `--force-trace-every 17` with `--force-trace-one`.

```sh
taskset -c 8-11 python3 tests/benchmarks/run.py chunkserver \
  --build-dir "$BUILD" --data-dir /data00/tmp --backend spdk-aio \
  --threads 1 --channels 1 --batch 1 --bytes 4096 --iterations 3072 \
  --sample-every 1 --client-sample-every 1 --force-trace-every 17 \
  --warmup 0 --trials 1 --output "$NEW_RESULT_DIR"
```
