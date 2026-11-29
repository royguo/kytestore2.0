# SDK RPC admission and scheduling

Queueing, fairness, contention and healthy requests sharing a runtime with stalled disks. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| b0c5d75 and d9baad1-based scheduling trials | [SDK Chunk RPC scheduling](#sdk-rpc-queue) | 2026-11-27 |
| 0dc0c5a working trees | [SDK read scheduling with a stalled disk](#sdk-rpc-scheduling) | 2026-11-26 |

<a id="sdk-rpc-queue"></a>

## b0c5d75 and d9baad1-based scheduling trials · SDK Chunk RPC scheduling

Measured on 2026-11-27.

Sixteen handles reading neighboring 4 KiB regions on one physical Chunk reached 55.53 MiB/s with one connection, up from 10.69 MiB/s with the earlier FIFO. The same sixteen handles doing sparse reads reached 9.99 and 9.88 MiB/s respectively. Serial 4 KiB PRead on the three distributed layouts showed a higher median latency in this campaign.

### Revisions and environment

Both Release builds used Clang 16 and libc++, Linux 5.15.120, and a shared 32-vCPU Intel Xeon Platinum 8582C host. The production SDKs connected over loopback to one RS, two MS processes backed by MySQL 8.4.13, and 14 separate CS processes. Each CS used a private 256 MiB SPDK AIO image on the same ext4 virtual block device. The 14 logical disks share the host storage and CPU. Physical NVMe saturation, cross-machine RTT, and independent disk failure domains require a different setup.

The baseline was the working tree based on `b0c5d75b8826`, including the existing EC read planner and MultiPRead work. Its source manifest SHA-256 was `5a762624a2e4ff1a8637ac156ac834087474489f5c2f36e465e52604680b3e7b`. The candidate added the fair per-Chunk queue, physical read scatter, and public deadline and failure semantics. Both used the same benchmark source. All reported medians are from runs on November 27, 2026, Beijing time.

| Build | Public SDK library SHA-256 | Physical Client library SHA-256 |
|---|---|---|
| Earlier FIFO | `ddfba750a6fa242e5520755f5c8ce0e1cbb3d26a2b99dff1afb4b2b14ef30009` | `ce6f013c3145e9f61d684433ca533b41715a9843de99ae9e38ad857b41c83b95` |
| Per-Chunk queue | `38a3bfe1e3676220060bfa7b72524ec887d076a98872ad9d2309db214c8f628f` | `a310c65034bbbfcf8bd19624832ba1f56cbd32603943049cf90f175453e639f3` |

### Queue cost

The single-owner simulation cycles through 1, 64 and 1,024 queued requests, with 1, 64 and 1,024 addressable Chunks. Each of 18 workloads processes a million operations. Its mixed distribution includes a hot Chunk, sparse peers, writes and one expiration per 29 admissions. The measured cost was 12.7–69.6 ns per operation including admission and selection. On one Chunk at depth 64, one million adjacent reads used 62,500 dispatches. The single-owner cost excludes locking and scheduling waits. [Single-owner results](samples/sdk-rpc/queue-simulation.csv)

A separate test puts 1, 8 or 16 native producers behind the same mutex and bounded queue as a single consumer. Each configuration completes 100,000 mixed requests. With 8–16 producers, throughput ranged from 194,000 to 243,000 operations/s. At depth 64 the P99 from admission to removal was 2.36–2.86 ms. At depth 1,024 it was 13.28–16.94 ms. Waiting to gain admission and network or storage time are excluded from those latency percentiles. [Concurrent results](samples/sdk-rpc/queue-contention.csv) · [Simulation source](../../tests/benchmarks/chunk_rpc_queue_bench.cc)

### Live disk reads

Five alternating old/new pairs reused the same Blob names and contents. Each handle read 256 verified 4 KiB ranges per pattern. The neighboring pattern interleaves the handles' positions, allowing one scatter RPC when requests meet in the disk queue. The random pattern uses a deterministic stride. Throughput and P99 below are medians of the five process results.

| Handles | Pattern | Earlier MiB/s | New, one stream MiB/s | New, two streams MiB/s | Earlier / new one-stream P99, µs |
|---:|---|---:|---:|---:|---:|
| 1 | Neighboring | 9.05 | 9.09 | 11.52 | 1,135 / 1,123 |
| 1 | Sparse | 8.00 | 8.06 | 8.69 | 1,270 / 1,229 |
| 16 | Neighboring | 10.69 | 55.53 | 48.36 | 8,803 / 2,229 |
| 16 | Sparse | 9.88 | 9.99 | 12.92 | 9,240 / 9,002 |

The second stream improved sparse throughput at depth 16 and reduced the gain from merging consecutive reads. One stream remains the default. [Disk workload](../../tests/benchmarks/sdk_disk_read_bench.cc)

### Distributed PRead and Append

Every layout reader warmed its connections with 48 one-MiB reads. Each of five inner repetitions then read 256 four-KiB ranges and 64 one-MiB ranges, checking the bytes. The table uses the median inner percentile for each process, followed by the median over the five process pairs. The Append workload used one UAW 8+3 writer, four 512 KiB stripes, and 4 KiB serial appends. It excluded the first stripe from timing and reopened the Blob to verify all bytes.

| Layout and operation | Earlier P50, µs | New P50, µs | Earlier P99, µs | New P99, µs |
|---|---:|---:|---:|---:|
| Replica 3, 4 KiB PRead | 271 | 326 | 1,044 | 1,058 |
| EC_AW 8+3, 4 KiB PRead | 274 | 309 | 1,051 | 1,065 |
| EC_UAW 8+3, 4 KiB PRead | 252 | 285 | 920 | 1,013 |
| Replica 3, 1 MiB PRead | 4,320 | 4,214 | 7,794 | 7,655 |
| EC_AW 8+3, 1 MiB PRead | 6,424 | 6,330 | 9,212 | 9,928 |
| EC_UAW 8+3, 1 MiB PRead | 6,486 | 6,271 | 10,417 | 10,373 |
| EC_UAW 8+3, 4 KiB Append | 814 | 738 | 2,381 | 2,519 |

Serial 4 KiB read P50 increased by 12.5–20.6% across the three layouts. EC_AW 1 MiB read P99 and UAW 4 KiB Append P99 also increased. Round-to-round variation was substantial, particularly for the three-copy reader. These samples establish a gain for coalescible reads and leave the cause of the serial latency changes open. An earlier exploratory run overlapped other disk-heavy tests and included a timeout in each build. The five repeated process pairs above ran separately from the unit and chaos campaigns, and all 55 invocations completed. [Read workload](../../tests/benchmarks/blob_read_bench.cc) · [Append workload](../../tests/benchmarks/blob_append_bench.cc)

### Concurrent reads and asynchronous writes

A separate five-pair run used a fresh cluster of the same configuration. A single-copy writer published 256 complete physical payload pages through Sync so its current physical Chunk could continue accepting Appends. Four read handles issued 1,024 verified 4 KiB reads from that prefix while the writer submitted 256 successive 4 KiB Appends in batches of eight. Both SDKs used one physical stream. The driver checked each callback offset, closed the writer and verified the full prefix and all appended bytes through a newly opened reader. All ten processes completed.

| Operation | Earlier / new P50, µs | Earlier / new P99, µs | Earlier / new MiB/s |
|---|---:|---:|---:|
| PRead, four handles | 869 / 577 | 1,998 / 1,647 | 16.45 / 23.84 |
| AppendAsync, depth eight | 1,369 / 747 | 2,005 / 1,464 | 4.11 / 5.96 |

Both bandwidth figures use the wall time until the readers and the writer finished. Their sum is the achieved mixed throughput. Write latency runs from submission to callback. Read latency includes verification against the expected bytes.

### Reproduction

Build both client variants in Release with libc++, plus `chunk_rpc_queue_bench`, `sdk_disk_read_bench`, `blob_read_bench` and `blob_append_bench`. Build the disk benchmark source from this revision against the headers of each variant. Point the driver at a disposable cluster with enough distinct nodes for UAW 8+3 and use a fresh prefix per campaign. The driver alternates execution order and records failed processes.

```sh
"$CANDIDATE/chunk_rpc_queue_bench"
"$CANDIDATE/chunk_rpc_queue_bench" --concurrent
python3 tests/benchmarks/sdk_rpc_compare.py --rs "$RS_ENDPOINT" --baseline "$BASELINE" \
  --candidate "$CANDIDATE" --prefix "$RUN_ID" --rounds 5 --output "$RESULT_DIR"
```

Per-process summaries and exit status are retained without host paths or transient network addresses. [Per-run measurements](samples/sdk-rpc/sdk-rpc-rounds.csv) · [Run manifest](samples/sdk-rpc/sdk-rpc-runs.csv) · [Comparison driver](../../tests/benchmarks/sdk_rpc_compare.py)

The accompanying correctness runs passed all 71 unit cases and both installed C/C++ consumers. Three SDK chaos seeds (2711–2713) each exercised 34 trials, including withheld, late and explicitly rejected Append receipts. A separate real-process campaign used base seed 4119 and three freshly bootstrapped seven-disk clusters. Each of the 13 cluster faults ran on each of Replica, EC_AW and EC_UAW, followed by reopening prior Blobs to verify their contents. Fault scenarios that deliberately pause services use explicit test deadlines. [SDK receipt cases](../../tests/chaos/sdk_chaos.cc) · [Cluster campaign](../../tests/chaos/cluster_chaos.py)

<a id="sdk-rpc-queue--batch-selection-after-sdk-wide-admission"></a>

### Batch selection after SDK-wide admission

On November 27, 2026, from 16:48 to 16:51 UTC+8, two Release builds based on `d9baad1e8351` used the per-Chunk
queue above. Both signalled the dispatcher on every admission. The earlier Client selected a batch as soon as a
disk lane became free. The revised Client selected it once the lane also owned an SDK-wide RPC permit. Both used the same Blob SDK
library (`372fd8aace17dc6eb56eefe0c4f21aedbe690b9e09647b13769805065a9811c0`). Physical Client SHA-256 changed
from `a310c65034bbbfcf8bd19624832ba1f56cbd32603943049cf90f175453e639f3` to
`c3ba05be077b1415463e1a0bfa788b82b02ce884137b8b44a2096209d26b040f`.

A deterministic wire test bound two disks to one SDK worker with one permit. The first disk held a read reply.
An Append on the second disk expired in its queue. Releasing the permit let that disk serve five pending calls
with three frames. It sent an 8 KiB read on Chunk A, a four-byte Append on Chunk B, then a sparse read on A.
The test checks both read buffers, both callers' Append offsets and a peak of one active RPC. The earlier binary
failed the queue-expiry assertion. [TCP regression test](../../tests/ut/client_parallel_test.cc)

Five alternating process pairs used the 14-CS loopback SPDK AIO setup described above. All 65 benchmark processes
completed. Each cell below gives the median process result. Public SDK read tests used warm connections. The
single-Chunk test interleaved sixteen read handles over neighboring 4 KiB extents on one stream.

| Public SDK workload | Earlier / revised P50, µs | Earlier / revised P99, µs | Earlier / revised MiB/s |
|---|---:|---:|---:|
| Replica 3, serial 4 KiB PRead | 254 / 269 | 807 / 939 | |
| EC_AW 8+3, serial 4 KiB PRead | 266 / 267 | 894 / 1,003 | |
| EC_UAW 8+3, serial 4 KiB PRead | 234 / 243 | 855 / 872 | |
| EC_UAW 8+3, serial 4 KiB Append | 663 / 653 | 1,267 / 1,456 | |
| One Chunk, 16 neighboring reads | 895 / 910 | 1,718 / 1,791 | 65.64 / 64.89 |

The gate test establishes the effect of permit contention. The healthy workloads showed similar neighboring-read
throughput and higher median serial read P99 in all three layouts. Within each layout three of five pairs had a
higher revised P99. Attributing those tails requires timings from the same individual Blob read at both the SDK and CS.
The same comparison driver and warmup procedure apply to both Client libraries. [All process results](samples/sdk-rpc/sdk-rpc-admission-runs.csv)

For the physical Client timing, each process opened one SDK I/O worker, one permit and one connection to the same CS.
It created a Chunk, appended a known page, warmed up with 64 UID-bound reads and verified 512 serial 4 KiB reads
into caller-owned buffers. Sampling was enabled for every request. The figures are medians of five per-process
arithmetic means. The Client recorded a revised queue wait of 9.09 µs (earlier 10.73), selection of 0.31 µs (0.47),
lane dispatch of 0.69 µs (0.72), socket send of 6.93 µs (6.67) and response-header wait of 143.06 µs (139.21).
Total physical Client time was 187.47 µs (186.47). Some stages overlap and each stage has its own median.

Each process then forced a server trace on one further verified read. In both builds the median of those five
traces was 118 µs from header receipt to response preparation, including 112 µs from backend submission to callback.
All ten reads issued one backend I/O. This interval includes SPDK AIO completion handling on a shared virtual
device. Public Blob PRead also includes SDK work outside the physical Client. [Sampled stages and server traces](samples/sdk-rpc/sdk-rpc-admission-stages.csv)

The final Clang/libc++ build passed all 71 unit cases. The Client wire regression passed 12 consecutive runs.
SDK chaos seeds 11271–11273 passed 24 trials each and exercised all 20 SDK fault sites. A separate seven-CS
SPDK AIO cluster with real RS, MS and MySQL processes ran seed 11820. Each of Replica, EC_AW and EC_UAW passed
both the stalled Append and the single-disk outage with caller retries, including data verification on reopen.
[SDK fault cases](../../tests/chaos/sdk_chaos.cc) · [Cluster trials](../../tests/chaos/cluster_chaos.py)

<a id="sdk-rpc-scheduling"></a>

## 0dc0c5a working trees · SDK read scheduling with a stalled disk

Measured on 2026-11-26.

Four outstanding reads to one stalled disk previously occupied all four shared request workers. This experiment measures when a separate healthy disk receives a fifth asynchronous PRead from the same SDK.

### Method

One SDK opened independent read handles, warmed two disk connections, and read verified 4 KiB values over loopback TCP. Scripted CS peers served the data. The slow peer held its first response for 120 ms. Additional reads for that disk shared the same connection. The healthy peer recorded request arrival. The application recorded submission return and callback completion against the same monotonic clock. Ten rounds rotated through zero, three and four held reads. In the four-read case, a separate handle also issued a synchronous control read after the asynchronous submission.

Both runs used Linux 5.15.120 on an Intel Xeon Platinum 8582C, with CPUs 0–31 available, no thread pinning, Clang 16, libc++ and a Release build. The previous implementation used a dedicated I/O thread per disk and native waiting in the coordinator. The pooled implementation used its defaults of two I/O threads and 64 in-flight CS operations. These peers exercise scheduling, framing and TCP. They perform no disk I/O.

| Working tree based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51` | Time on 2026-11-26 (UTC+8) | SDK shared library SHA-256 | Chunk Client shared library SHA-256 |
|---|---|---|---|
| Previous Blob path | 12:11:23–12:11:25 | `9db930d765a73a1c60b45b552e3c208b7562407e783b5cb93fa6e6353529e62d` | `db3ebe79c6c390bdacd3846cb152c51360b617e9569ee56986c2ae9bba4cd9db` |
| Pooled network and coroutine waits | 12:39:24–12:39:26 | `0d283f4453037ebf95b517f3292ebac146edd053920e3c168600d649c26166ed` | `7df06d0e8057c327c4a1796e2a8f9d3a7efa29f754c6959912d6c9ff4c6ea275` |

### Median elapsed microseconds from healthy submission

| Held reads | Previous submit return | Pooled submit return | Previous peer arrival | Pooled peer arrival | Previous callback | Pooled callback |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 4.5 | 8.5 | 361.5 | 452.5 | 578.5 | 781.0 |
| 3 | 2.5 | 8.0 | 404.0 | 396.5 | 586.5 | 634.5 |
| 4 | 3.0 | 8.5 | 120,910.5 | 602.5 | 121,212.5 | 866.5 |

With all four reads outstanding, the healthy peer received the request before the stalled peer was released in every pooled round. With no held reads the median callback was 202.5 µs slower in this sample. Ten observations on a shared host measure this scheduling case only. [All 60 observations](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-26-sdk-rpc-scheduling.csv)

The `slow_disk_isolation` regression in `sdk_chaos` uses one physical network thread. At an RPC limit of two, it requires the healthy read to finish while the slow peer is still held. At a limit of one, it verifies that the second disk waits and then completes. Both paths check returned bytes and peak slot usage. Run the following command from a fault-enabled build. [Regression fixture](../../tests/chaos/sdk_chaos.cc)

```sh
./sdk_chaos --output /tmp/kyte-sdk-isolation --seed 17001 --rounds 2 --trials 18 --require-fault-coverage
```
