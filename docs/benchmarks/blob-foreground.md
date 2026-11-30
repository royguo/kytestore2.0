# Blob foreground I/O

Application-to-disk comparisons across layouts, copies, CPU and frame compression. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| 679dbc6 | [Concurrent SDK writers on SPDK AIO after range publication](#range-worker-sdk) | 2026-12-01 |
| d00c2f9 | [Independent SDK processes writing to one cluster](#shared-cluster-writers) | 2026-11-30 |
| 53a35d6 and 6c677b5 | [Single-SDK concurrent Blob writers](#concurrent-writers) | 2026-11-30 |
| 2b3c58c and allocation candidate | [Blob foreground I/O](#blob-foreground-path) | 2026-11-26 |
| 7e54e04 and accepted SDK path changes | [Scatter reads, repeated Sync, EOF and tail truncation](#accepted-sdk-paths) | 2026-11-29 |

<a id="range-worker-sdk"></a>

## Concurrent SDK writers on SPDK AIO after range publication

The 2026-12-01 Release build of `679dbc6` used Clang 16 and libc++, one SDK, one RS, one MS, PostgreSQL 15.19
on tmpfs with synchronous commit, and eight real CS processes over loopback. Each CS had its own 1 GiB SPDK AIO
image. All images shared one virtual block device. Eight concurrent writers produced two waves of eight 32 MiB
Blobs. Each writer used 512 KiB Appends, a 512 KiB EC_UAW 4+2 stripe, an explicit Sync and a Close.
The SDK used eight I/O threads and two connections per disk. CS bandwidth caps and the background page scrub
were disabled. Each repetition used a fresh cluster. Readback and the final Seal queue check ran after timing.

| Public SDK metric | Median of three completed runs | Range |
|---|---:|---:|
| Logical throughput during Append windows | 226.58 MiB/s | 225.95–227.81 MiB/s |
| Logical throughput including Create, Open, Sync and Close | 207.20 MiB/s | 206.43–208.00 MiB/s |
| Append P99 | 92.98 ms | 91.00–93.26 ms |
| Sync P99 | 12.02 ms | 11.67–13.02 ms |
| Close P99 | 31.86 ms | 30.29–34.05 ms |

Two additional runs with strict verification exited on a 4 KiB PRead timeout immediately after the Close wave.
They are recorded separately and contribute no throughput sample. All eight CS processes logged a pending SPDK
metadata callback in the same interval. This setup cannot isolate the cost of shared storage, CS scheduling or
queued Seal work. A successful Close made the EOF visible even when a first physical read timed out.

In the three completed runs, the verification client allowed explicit retries of temporary read errors for at most
15 seconds per 4 KiB read. This affected only post-timing verification. The foreground Append, Sync and Close
deadlines stayed fixed. Each run needed one additional PRead. All 96 first/last-block reads returned the expected
bytes, failed attempts exposed zero valid bytes, and the MS confirmed all 384 physical units over the three runs.
The default benchmark still requires a successful first read. Repeat on independent devices to size a deployment.
[Completed samples](samples/sdk-rpc/679dbc6-spdk-aio-writers.csv) · [Strict failures](samples/sdk-rpc/679dbc6-spdk-aio-first-reads.csv) · [Single-call range timings](blob-sync.md#range-publication)

```sh
python3 tests/benchmarks/sdk_writers_postgres.py --build "$BUILD" --writers 8 --waves 2 \
  --total-mib 512 --append-kib 512 --sync-before-close --spdk-aio-disk-mib 1024 \
  --verify-read-retry-ms 15000 --rounds 3 --output sdk-spdk-aio.csv
```

<a id="shared-cluster-writers"></a>

## Independent SDK processes writing to one cluster

On 2026-11-30 (UTC+8), one, two and four independent SDK processes at `d00c2f9` shared one RS, one MS, PostgreSQL 15.19 on tmpfs and eight RAM-backed CS processes on a 32-vCPU Xeon Platinum 8582C host. The Release build used Clang 16 and libc++. Each SDK wrote independent 4 GiB Blobs using EC_UAW 4+2, 512 KiB stripes and 512 KiB synchronous Appends. Each opened eight RPC threads with two connections per disk. The CS bandwidth limits were disabled. Writes used loopback TCP, real EC encoding, the CS protocol and a volatile payload backend. The production defaults for MS and its PostgreSQL connection pool applied. [Single-process setup](#concurrent-writers)

The harness launched a copy of the public SDK writer driver per process, waited until all instances initialized, then released them together. Aggregate bytes were divided by the common monotonic interval from the earliest Create to the last successful Close. The Append interval ran from the earliest Append to the last validated Append acknowledgement. Each instance reopened its Blobs and verified the first and last 4 KiB. The harness checked the complete Seal count and the empty MS Ready index before releasing the clients. All 18 independent trials passed, covering 189 Blobs, 756 GiB and 24,192 physical Seal receipts. Each table cell is the median of three fresh clusters, with configuration order varied across rounds. [Writer driver](../../tests/benchmarks/sdk_writer_bench.cc) · [Per-trial data](samples/sdk-rpc/d00c2f9-multi-sdk-writers.csv)

| SDK processes | Full lifecycle GiB/s, one writer per SDK | Full lifecycle GiB/s, eight writers per SDK | Append GiB/s, eight writers per SDK | MS cores during Append, eight writers per SDK | Combined CS cores during Append, eight writers per SDK |
|---:|---:|---:|---:|---:|---:|
| 1 | 0.42 | 4.09 | 4.22 | 0.021 | 3.46 |
| 2 | 1.34 | 7.33 | 7.63 | 0.023 | 6.16 |
| 4 | 5.22 | 7.95 | 8.15 | 0.070 | 6.58 |

At eight writers per SDK, adding a second SDK raised full lifecycle throughput by 79%. Doubling again raised it by 8%. The four-SDK rate implies about 254 physical Seals/s. With four MS RPC workers and eight database connections, the independent 128-disk workload on tmpfs PostgreSQL processed a median 3,783 Seals/s. The shared-host plateau occurred well below that measured metadata load. CPU measurements cover the Append interval, while acceptance of physical receipts can continue after Close. Locating the data-path limit requires varying CS placement or placing the clients and servers on separate hosts. [MS control workload](metaserver.md#ms-postgres-capacity)

<a id="concurrent-writers"></a>

## Single SDK with concurrent Blob writers

One public SDK instance served independent writer handles over TCP. Each application thread created and opened one Blob, synchronously appended 512 KiB at a time, checked every acknowledged offset and length, then closed its handle. Every Blob used EC_UAW 4+2, a 512 KiB stripe and 64 MiB physical Chunks. Each 4 GiB Blob filled 16 Groups and generated 128 physical Seal tickets. The SDK used eight physical RPC threads, two connections per disk, 256 in-flight RPCs, a 4 GiB memory budget and a five-second Append deadline. The driver recorded definitive control-plane Busy retries and failed the trial on any unsuccessful Append.

The 32-vCPU Intel Xeon Platinum 8582C host ran Clang 16 with libc++ in release mode, one RS, one MS, PostgreSQL 15.19 on tmpfs and eight registered CS processes. Each CS ran its production TCP, CRC, local Chunk and lifecycle journal paths. A benchmark-only ChunkFS used RAM for payload writes, retaining the first two and last 64 pages of each physical unit. The driver reopened each Blob and verified its first and last 4 KiB. It then required MS to confirm every physical ticket. This measures one host with shared CPU and loopback bandwidth; the experiment does not measure NVMe persistence or cross-host bandwidth.

**Append** counts logical user bytes over the interval from the first writer's first Append to the last writer's final acknowledgement. **Create through Close** counts the same bytes from concurrent Create to the last successful Close, including Open and Group creation. Verification and physical receipt drain run after the timed foreground interval. CPU cores denote process CPU seconds per elapsed foreground second and include SDK and application callers. Each reported percentile is computed within a trial. Close contributes one sample per writer; the single-writer Close entry is the median of three individual calls. Each trial starts new RS, MS and CS processes with an empty database on the campaign’s PostgreSQL instance.

### Four-GiB Blobs with 512 KiB Append

The throughput and latency columns are medians of three fresh clusters per configuration on 2026-11-30. The Seal columns sum all three runs. Production build `6c677b5` includes the per-disk background limit. Every configuration passed immediate post-Close readback and eventually confirmed every physical decision. [Per-run throughput, latencies, CPU and receipts](samples/sdk-rpc/6c677b5-concurrent-writers.csv) · [Measured binaries](samples/sdk-rpc/6c677b5-concurrent-writers-binaries.csv)

| Concurrent writers | Append GiB/s | Create through Close GiB/s | Append p99 ms | Close p99 ms | CS receipts following SDK submission | MS fallback receipts |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 0.43 | 0.43 | 1.93 | 13.6 | 384 | 0 |
| 8 | 4.18 | 4.06 | 3.62 | 73.9 | 3,072 | 0 |
| 16 | 3.91 | 3.84 | 7.12 | 115.5 | 6,144 | 0 |
| 32 | 3.86 | 3.81 | 12.38 | 268.2 | 12,288 | 0 |
| 64 | 3.87 | 3.83 | 21.09 | 445.7 | 23,709 | 867 |

Eight writers sustained 4.17–4.21 GiB/s of acknowledged Append and used about 5.7 SDK process CPU cores. Increasing concurrency to 64 raised tail latency and produced 867 worker receipts out of 24,576 after the five-second first claim expired. Across the 15 trials the SDK acknowledged 1,452 GiB and MS confirmed all 46,464 expected physical decisions. A separate 512 MiB-per-Blob sweep reached 96 writers. At 96 the median was 4.06 GiB/s for Append and 3.91 GiB/s for the full lifecycle. This shorter sweep included normal host activity; use the repeated 4 GiB workload for steady-state sizing.

Before the per-disk submission limit, an eight-writer pilot timed out on a post-Close read. The SDK now lets at most one background Seal batch per bound disk compete with foreground I/O. Other Seal submissions wait on their existing cooperatively scheduled jobs. Repeating the same 4 GiB workload passed immediate readback at 8, 16, 32 and 64 writers.

The previous `53a35d6` baseline used the same SDK driver and CS fixture compiled against its original SDK and servers. It already finalized physical units asynchronously. The measured change retires the idle writer session in the publication transaction and moves initial physical delivery to the SDK. Both paths use the real MS store and require eventual durable confirmation. [Baseline and candidate samples](samples/sdk-rpc/6c677b5-concurrent-writers.csv)

| Writers | Previous → updated full lifecycle GiB/s | Previous → updated Close p99 ms | Change in Close p99 |
|---:|---:|---:|---:|
| 8 | 3.96 → 4.06 | 81.0 → 73.9 | −8.7% |
| 16 | 3.79 → 3.84 | 166.9 → 115.5 | −30.8% |
| 32 | 3.75 → 3.81 | 290.8 → 268.2 | −7.8% |

The baseline issued all 21,504 Seals from the MS worker across these runs. The updated path recorded all 21,504 at the reporting disks before worker takeover at these same writer counts. Foreground throughput increased by 1.2–2.4% across the matched medians. The larger effects were reduced worker traffic and shorter Close latency.

### SDK network concurrency

A second sweep kept 16 writers and a 512 KiB Append, with 1 GiB per Blob and three fresh clusters per setting. The request policy and EC worker pools were unchanged. Moving from one to two connections per disk at eight network threads raised the median Append rate by 15.0%. Increasing the network thread count to 16 produced a lower median on this host. Each run also queried the PostgreSQL ready index after acknowledgement and required it to be empty. [Per-run configuration samples](samples/sdk-rpc/6c677b5-concurrent-writers.csv)

| SDK network threads | Connections per disk | Append GiB/s | Create through Close GiB/s |
|---:|---:|---:|---:|
| 4 | 2 | 2.54 | 2.45 |
| 8 | 1 | 3.30 | 3.14 |
| 8 | 2 | 3.79 | 3.59 |
| 16 | 2 | 3.66 | 3.43 |

A separate 4 GiB verification repeated 8 and 64 writers with the same indexed database check. Eight writers reached 4.25 GiB/s Append and 4.12 GiB/s through Close. At 64, the rates were 3.87 and 3.83 GiB/s. All 9,216 expected physical tickets were confirmed, including 238 completed on fallback, and the ready index held zero entries in both runs. These independent runs are recorded under `ready_index_4g` and are excluded from the three-trial medians. [Verification samples](samples/sdk-rpc/6c677b5-concurrent-writers.csv)

### Reproduction

Build the release targets using the Photon and SPDK dependency prefixes from the build guide. The CS benchmark uses the production CS host linked to a RAM payload backend. The driver requires Linux and the PostgreSQL server tools used by the test fixtures. Use a new CSV path for each invocation. Optional `--log-dir` retains each server's logs and `--worker-only` selects the earlier MS metrics contract for the control build.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DKYTE_BUILD_BENCHMARKS=ON \
  -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=ON -DPHOTON_ROOT="$PHOTON_ROOT" -DSPDK_ROOT="$SPDK_ROOT"
cmake --build build --parallel --target sdk_writer_bench sdk_writer_mock_cs kytestore_rootserver kytestore_metaserver
python3 tests/benchmarks/sdk_writers_postgres.py --build build --output writers.csv \
  --writers 1,8,16,32,64 --rounds 3 --total-mib 262144 --max-blob-mib 4096
```

<a id="accepted-sdk-paths"></a>

## Accepted SDK path changes

The experiments used one RS, two MS processes, seven SPDK AIO CS processes and MySQL 8.4 on one 32-vCPU host. Group transitions were accelerated with 128 KiB physical Chunks and a four-second writer lease. Each result compares the indicated workload against its recorded baseline. [Experiment report and per-run samples](https://github.com/royguo/kytestore2.0/blob/68966c4f5c22b2fe528ac249c21f6613a6b14e0a/docs/benchmarks/blob-foreground.md#sdk-api-paths)

| Change on main | Measured workload | Result |
|---|---|---|
| `640707e` merge overlapping scatter reads | Identical, contained or partially overlapping ranges across Replica, EC_AW and EC_UAW | P50 fell 88–93%. The adjacent and sparse controls stayed within 5%. |
| `23a3552` confirm an unchanged Sync | Four-group writer, 64-group read fixture | P50 7.39 → 1.11 ms. |
| `0a7f30f` confirm an unchanged EOF | Reader at EOF on a 64-group Blob | P50 1.865 → 0.793 ms. Two long-lived readers also observed growth after every tested Sync and Close. |
| `4bf21c7` batch retirement in tail truncation | Remove 16, 63 or 129 two-copy groups | Latency fell 27%, 29% and 39%, respectively. Each trial reopened the Blob, appended at the released offset and verified the contents. |

<a id="blob-foreground-path"></a>

## 2b3c58c and allocation candidate · Blob foreground I/O

Measured on 2026-11-26.

On a healthy 8+3 group, one aligned 1 MiB PRead issued sixteen successive 64 KiB reads. The three-copy layout served the same range with one direct read. Both EC layouts also served an aligned 4 KiB PRead with one direct read. [Per-round results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-blob-foreground/read.csv)

### Setup

The initial runs took place on 2026-11-26 from 19:23 to 19:29 China Standard Time. The SDK and servers were built from `2b3c58cb26c5e61e8ea20ce6c2de48133c87209b` on main, Release, Clang 16 and libc++, with fault injection disabled. One RS, two MS processes, MySQL and fourteen independent CS processes communicated over loopback. Each CS had a distinct node identity and a private 128 MiB SPDK AIO image on the same ext4 virtio device. The host exposed 32 vCPUs on a Xeon Platinum 8582C and ran Linux 5.15.120. CS used jemalloc and the normal direct-I/O completion acknowledgement. Services and SDK used the host's available CPU set. Isolated codec tests were pinned to CPU 30.

| Binary | SHA-256 |
|---|---|
| CS | `4de6feeb4a718ab06255879379733c4cc6c066c8a52968c0279daf93bee25e8d` |
| MS | `777fc3543819021cb7225a33c0436d2e1eff3df08fd0cae2507793c5691aca63` |
| RS | `eb365a091d7c84a84951283152951db5dc3053c12003714713285341c84cf0bb` |
| Chunk Client | `9abad81d1bd1524e08f40c76f7fec6d63f178fe6ba7dce2c5f7a42c9bac89293` |
| Baseline Blob SDK | `358fa36c777d0b6f46bcd4a585f5effc29eb46a04cbaa667d6a4c09782aec59a` |
| Blob SDK with the receipt change in `403bf74` | `c0d9b188f7e2309bd53b8c405ed676fd98cc92e5c2e25835db89ceddeb072eef` |

### Healthy reads

One SDK per layout wrote the same deterministic 4 MiB Blob, closed the writer and opened a reader. The EC stripe was 512 KiB across eight data units. Each physical Chunk had the default 64 MiB capacity. Six 1 MiB reads warmed each reader. Five rounds rotated the layout order. Each round issued 32 synchronous requests at each size, cycling through four offsets one MiB apart within one group. All 960 measured reads returned the expected length and content. Timing excluded byte comparison and metrics collection.

| Layout | 4 KiB P50 / P95, µs | 1 MiB P50 / P95, µs | Direct extents per 4 KiB / 1 MiB |
|---|---:|---:|---:|
| Three copies | 291 / 798 | 3,352 / 4,164 | 1 / 1 |
| EC_AW 8+3 | 259 / 594 | 10,950 / 12,722 | 1 / 16 |
| EC_UAW 8+3 | 244 / 784 | 9,653 / 12,193 | 1 / 16 |

Each latency is the median of the five corresponding round percentiles. Every round had exactly the listed ratio of successful direct extents to calls. The mapper stops at a packet boundary and the single-group loop waits for each response before issuing the next. The direct route reads one CS per extent in this healthy case. Reads spanning distinct known groups can already run concurrently. These shared-device, queue-depth-one measurements establish the serialization and its cost in this setup. Fleet throughput, independent NVMe latency and mixed-workload tail latency require separate measurements. [Range mapping](../../src/common/blob_read_map.cc) · [SDK group traversal](../../src/sdk/blob_pread.cc) · [Direct and degraded routing](../../src/sdk/blob_reader.cc)

### CPU and scheduling

At 19:38, two separate reruns of the checked-in `blob_read_bench` with the receipt change verified another 1,920 reads and reproduced every extent count. The first sampled user CPU at 399 Hz, attributing 2,990 samples to the fourteen live CS processes. Photon yield, Photon idler and SPDK tick reads together accounted for 1,870 samples (62.5%). The CS hardware CRC routine accounted for 45 (1.5%). This records CPU while the processes run, including polling and idle work, and does not measure time a request spent waiting for disk or the network. The SDK process yielded only 85 user samples, including 24 in the benchmark's data comparison. This sample is too small to rank SDK functions precisely. [CPU sample counts](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-blob-foreground/cpu-samples.csv)

The second run counted 19,030 native context switches, 784 migrations and 584 ms of task CPU for the benchmark application and its SDK threads over 5.23 seconds. The scope includes three Creates, writes, warm-up, reads, verification, Close and Delete. Native context switches do not count Photon coroutine transfers. Request-level queue and wake timestamps are needed to attribute a specific RPC's wall time. A separate earlier tracing run correlated CS submission, kernel block completion and callback arrival. [CS latency attribution](storage-engines.md#server-io)

<a id="blob-foreground-path--one-busy-disk"></a>

### One busy disk

At 19:40–19:41 the production-built `chunkserver_bench` isolated the number of persistent TCP lanes between one Chunk Client and one CS owner. Eight synchronous producers each used an independent Chunk, with 256 appends of 4 KiB followed by 256 verified reads per producer. Each trial formatted a new SPDK AIO image on the same device. This harness embeds the client and server in one process and uses an in-memory lifecycle fixture. It exercises the real TCP, RTC and SPDK data path. The owner was pinned to CPU 12 and the client side to CPUs 13–16. Four rounds varied the order of the 1, 2 and 4 lane configurations. Batching was disabled and both latency samplers used 1 in 16. The benchmark binary SHA-256 was `587fae97bc1071c80958904c744462c52858b54d57422463b37fa8f8a2d0c0bd`. [Per-trial results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-blob-foreground/connection-lanes.csv) · [Queue and DMA counters](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-blob-foreground/lane-queues.csv)

| Lanes | Read / Append MiB/s | Read / Append P99, µs | Read / Append mean client queue wait, µs | Peak request DMA |
|---:|---:|---:|---:|---:|
| 1 | 17.0 / 11.5 | 3,332 / 3,964 | 1,566 / 2,208 | 256 KiB |
| 2 | 21.4 / 12.4 | 2,716 / 3,887 | 1,000 / 1,843 | 512 KiB |
| 4 | 36.0 / 22.8 | 1,727 / 2,309 | 407 / 745 | 1 MiB |

Throughput and P99 are medians of the four trials. Queue means are weighted by the number of sampled requests. Each operation generated one data submission and the device reached one, two or four pending I/Os respectively. Every trial retained 8 MiB of warm request DMA and reported zero rejected DMA acquisitions. This measures the cost of a single lane under contention and the buffer cost of allowing overlap. It does not establish a default lane count for every Blob SDK or deployment.

<a id="blob-foreground-path--append-allocations"></a>

### Append allocations

A 4 KiB UAW Append in this workload touched four slots. The original SDK allocated four 408-byte receipts together, validated each reply and then used only the confirmed EOF in the UAW proof. The change keeps every reply check and advances the verified ends only after the entire fan-out succeeds. Two pairs of runs counted allocations of exactly 1,632 bytes at the application's C++ allocation boundary. Each run included 512 appends and a complete readback. The count fell from 512 to zero in both pairs. [Allocation counts](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-blob-foreground/receipt-allocations.csv) · [Write path](../../src/sdk/blob_io.cc)

Four additional pairs alternated the two SDKs against identical server binaries with instrumentation disabled. Each run discarded the first 128 of 512 appends to warm the connections and fill a stripe. Every returned offset and the complete reopened Blob were verified. The table pools 1,536 measured appends per build. Only one of four individual round medians improved, so the result establishes an allocation reduction without a repeatable end-to-end latency gain. [Per-Append samples](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-blob-foreground/append.csv.gz)

| 4 KiB Append | P50, µs | P95, µs | P99, µs |
|---|---:|---:|---:|
| Before | 659 | 1,544 | 2,104 |
| After | 645 | 1,520 | 2,200 |

The isolated SDK encoder completed a 512 KiB stripe in 1,227 µs when given the entire stripe, 5,795 µs in eight 64 KiB calls, or 6,105 µs in 128 calls of 4 KiB. Each number is the median of five runs of 36 stripes, with one checksummed warm-up stripe. This run at 19:33 includes encoding, tail bookkeeping and redo construction for each increment. It excludes network and disk. [Encoder samples and checksums](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-blob-foreground/encoder.csv) · [Encoder benchmark](../../tests/benchmarks/uaw_encode_bench.cc)

### Optional RPC compression

The data RPC currently sends the application bytes. A separate test measured LZ4 1.9.4 on two synthetic inputs, a deterministic pseudorandom stream and the first 4 KiB of the baseline README repeated to the required length. Five alternating rounds each timed 240 encodes and 240 decodes and verified the round trip. The times below are medians of round means with warm buffers. [Raw compression results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-blob-foreground/lz4.csv) · [Standalone probe](../../tests/experiments/blob_rpc_lz4_probe.c)

| Input | Logical bytes | Encoded bytes | Encode / decode, µs |
|---|---:|---:|---:|
| Pseudorandom | 65,536 | 65,794 | 5.35 / 1.84 |
| Repeated text | 65,536 | 3,081 | 9.16 / 3.96 |
| Pseudorandom | 1,048,576 | 1,052,690 | 59.43 / 45.27 |
| Repeated text | 1,048,576 | 7,024 | 67.12 / 46.16 |

For the 1 MiB text case, the bytes saved represent approximately 83 µs of ideal serial transmission at 100 Gbit/s or 333 µs at 25 Gbit/s. Encoding and decoding cost 113 µs combined. This arithmetic excludes protocol overhead, overlapping work and congestion. The compression distribution of customer Blobs remains unmeasured.

### Reproduction

Build the benchmark targets with `KYTE_BUILD_BENCHMARKS=ON` and `KYTE_ENABLE_FAULT_INJECTION=OFF`. Use a disposable cluster with at least fourteen independently eligible disks and fresh Blob names. The original read driver used the public SDK as an external application. The checked-in benchmark repeats its geometry, sampling and byte checks and deletes its three Blobs after a successful run. The append benchmark retains its named Blob. The optional compression probe only requires development headers and the LZ4 library on the benchmark host.

```sh
cmake --build "$BUILD" --target blob_read_bench blob_append_bench chunkserver_bench uaw_encode_bench
"$BUILD/blob_read_bench" "$RS_HOST_PORT" "$NEW_PREFIX"
"$BUILD/blob_append_bench" "$RS_HOST_PORT" "$NEW_BLOB_NAME"
taskset -c "$BENCH_CPUS" "$BUILD/chunkserver_bench" --backend spdk-aio --directory "$EMPTY_DIR" \
  --mode chunks --channels 4 --batch 1 --threads 8 --bytes 4096 --iterations 256 \
  --sample-every 16 --client-sample-every 16 --metrics-output "$METRICS_CSV"
taskset -c "$BENCH_CPU" "$BUILD/uaw_encode_bench" 524288 36
cc -O3 tests/experiments/blob_rpc_lz4_probe.c -llz4 -o "$BUILD/blob_rpc_lz4_probe"
git show 2b3c58c:README.md > "$BUILD/blob-rpc-seed"
taskset -c "$BENCH_CPU" "$BUILD/blob_rpc_lz4_probe" "$BUILD/blob-rpc-seed"
```
