# EC read planning by packet size and in-flight bytes

On a healthy 8+3 group with a 512 KiB stripe, the SDK served an aligned 1 MiB PRead with eight 128 KiB direct RPCs. The baseline issued sixteen successive 64 KiB RPCs. In the paired same-Blob experiment, median EC_AW latency fell from 12.16 to 6.48 ms and EC_UAW from 13.64 to 6.43 ms. The replicated control used one RPC in both builds. [Per-round measurements](../../../tests/benchmarks/results/2026-11-26-ec-read-planner/foreground.csv)

## Setup

The measurements ran between 21:08 and 21:38 China Standard Time on November 26, 2026. The baseline SDK was built from `b0c5d75b8826930eafd707a2d32f21ee1fbd7ca3` on main. The candidate was the read-planner patch on the same revision. Both used Clang 16, libc++, Release and production libraries with fault injection disabled. Each benchmark cluster used an actual MySQL, one RS, two MS processes and fourteen CS processes on loopback. Each CS had its own node identity and a 256 MiB SPDK AIO image. All images shared one ext4 virtio device on a 32-vCPU Xeon Platinum 8582C running Linux 5.15.120. Physical Chunks had the default 64 MiB capacity. The SDK used its default two network threads and 64 in-flight RPC slots.

| Artifact | SHA-256 |
|---|---|
| Baseline SDK | `c0d9b188f7e2309bd53b8c405ed676fd98cc92e5c2e25835db89ceddeb072eef` |
| Byte-window-only SDK | `3016dab1324f77f13e0a562a7bf440ac849e075b934d6049e7b39641e561a8e5` |
| Integrated SDK with group contention input | `825caae316a5154838d4fcf482ddd4630610e3eef67e596c84520a59ba4143f0` |
| Integrated Chunk Client | `4ca9daebc7e99b6d29b6ff93211edcef8fb7e9d82f47f13848f508437dac2795` |
| Common CS executable | `10def66c436df144244089f350de9eab9da533c2c017766530da0cb82de28a88` |
| Driver for paired single reads and size sweeps | `36e0fcd2a8d2aac1b4bbf7442268bfb886932bdb4c524d05ee3e1217229de747` |
| Driver including the steady mixed-only mode | `2fbcb5ad45f7504328916d7034ac7f64f9e5ba1a83b23d894dfdb6a91648e653` |

## Paired same-Blob reads

The baseline and integrated SDK each opened the same previously written Blob for a layout. Each process warmed the handle with 48 MiB of reads, then ran five rounds of 256 synchronous 4 KiB requests and 64 synchronous 1 MiB requests. The three experiment pairs alternated binary order and rotated layout order. Every PRead verified the length and content against the original data. Verification was outside the individual latency timer. The table shows medians of the fifteen round percentiles for each build, from 28,800 measured requests in total. P99 for a round of 64 large reads is the largest observation in that round. [Measurements, phase `fair`](../../../tests/benchmarks/results/2026-11-26-ec-read-planner/foreground.csv)

| Layout | 4 KiB P50 before / after, µs | 4 KiB P99 before / after, µs | 1 MiB P50 before / after, ms | 1 MiB P99 before / after, ms | Direct RPCs per 1 MiB before / after |
|---|---:|---:|---:|---:|---:|
| Three copies | 298 / 275 | 1,050 / 997 | 6.09 / 5.15 | 7.63 / 7.72 | 1 / 1 |
| EC_AW 8+3 | 267 / 262 | 848 / 930 | 12.16 / 6.48 | 16.00 / 8.55 | 16 / 8 |
| EC_UAW 8+3, complete stripes | 277 / 303 | 1,034 / 962 | 13.64 / 6.43 | 17.12 / 9.57 | 16 / 8 |

All three layouts used one RPC per aligned 4 KiB request. The stable changes across the pilot and integrated runs were the EC RPC reduction and the lower 1 MiB EC latency. Small-read and replica-control timings varied with the run and source disk. All fourteen servers shared a backing device. Independent-NVMe scaling needs a separate measurement.

## Selecting a scheduling policy

A packet is one data column's contribution to one stripe. The planner coalesces adjacent packets of the same physical Chunk and receives their bytes directly into the caller's scattered destinations. The input policy specifies a per-column size target, a concurrency count and a concurrent direct-byte target. It combines these limits with actual geometry, the request's offset and length, eligible columns, and the group and UAW protection boundaries. A single natural packet can exceed the byte target. A short read touching two packets requests only their overlaps. [Planner](../../../src/sdk/blob_read_planner.h) · [Executor](../../../src/sdk/blob_read_columns.cc)

The tuning run used three shuffled passes over eight fixed policies on EC_AW 8+3 with a 512 KiB stripe. Each SDK wrote and verified a fresh 16 MiB Blob. Its placement, warm-up, working set and read order differ from the same-Blob experiment above. Compare timings within each experiment. The mixed phase used three handles issuing continuous 4 MiB reads and one handle issuing 1,024 random-position 4 KiB probes. The throughput column includes verified bytes from all four handles. The small-read P99 column covers the probes. Each entry is the median of three runs. [Size and concurrency sweep](../../../tests/benchmarks/results/2026-11-26-ec-read-planner/sweep.csv)

| Per-column target | Max RPCs | QD1 1 MiB P50, ms | Mixed 4 KiB P99, ms | Mixed MiB/s |
|---|---:|---:|---:|---:|
| 64 KiB | 4 | 3.76 | 14.19 | 136.50 |
| 128 KiB | 4 | 2.30 | 25.86 | 145.06 |
| 256 KiB | 1 | 6.73 | 9.43 | 137.69 |
| 256 KiB | 2 | 4.09 | 25.68 | 149.83 |
| 256 KiB | 4 | 2.21 | 40.14 | 150.24 |
| 256 KiB | 8 | 1.58 | 48.50 | 150.50 |
| 512 KiB | 4 | 2.22 | 80.10 | 155.88 |
| 64 MiB protocol ceiling | 4 | 2.35 | 80.74 | 153.43 |

An additional three alternating pairs kept the 256 KiB per-column target and compared fixed concurrency of four with a 512 KiB concurrent direct-byte target. The byte-aware policy retained four-way concurrency for 128 KiB column reads and reduced it to two for 256 KiB reads. Mixed small-read P99 fell from 45.51 to 24.24 ms. Aggregate throughput moved from 148.81 to 145.53 MiB/s. This comparison isolates the effect of scheduling policy between two coalescing implementations. The integrated SDK also completed the full size sweep with 4+2 and a 64 KiB stripe and with 2+1 and a 2 MiB stripe. A healthy aligned 1 MiB read issued four 256 KiB RPCs and one 1 MiB RPC respectively. [Paired and additional geometry results](../../../tests/benchmarks/results/2026-11-26-ec-read-planner/sweep.csv)

## Concurrent scans of one group

Three additional passes rotated the baseline, the byte-window-only SDK and the integrated SDK. In the last implementation a table of 256 counters (1 KiB on this build) estimates the number of concurrent multi-packet scans sharing a group in one SDK. A competing scan falls back to single natural packets at the next planning boundary. Each handle can continue submitting work while other handles wait for independent disks. Single-packet reads bypass the counters. [Group activity](../../../src/sdk/blob_read_slots.h)

| Workload | Baseline | Byte window only | With group activity |
|---|---:|---:|---:|
| QD1 4 MiB P50, ms | 52.05 | 28.30 | 26.78 |
| QD1 4 MiB, MiB/s | 76.12 | 154.22 | 164.51 |
| QD1 16 MiB P50, ms | 198.80 | 107.18 | 107.03 |
| QD1 16 MiB, MiB/s | 78.93 | 132.30 | 139.61 |
| First 1,024 mixed probes, 4 KiB P99, ms | 2.60 | 24.43 | 4.53 |
| First 1,024 mixed probes, total MiB/s | 206.98 | 148.38 | 124.58 |

The short mixed phase started immediately after the size sweep. The group-activity input recovered much of the small-read latency, and this transition still showed a throughput regression against the baseline. Large-read latency and aggregate mixed throughput measure different consequences of the policy. [Size-sweep measurements, phase `fairbulk`](../../../tests/benchmarks/results/2026-11-26-ec-read-planner/sweep.csv)

A separate steady-state experiment ran only the mixed workload against one reused 16 MiB Blob and identical CS placement. All four handles warmed together for three seconds, then each process timed 8,192 small probes while three scans continued. Three alternating pairs produced 49,152 timed probes and verified all bulk reads. The short-transition throughput gap did not persist in this steady workload. These measurements do not attribute the transition cost to a specific SDK, server or device stage. [Steady mixed measurements, phase `steady`](../../../tests/benchmarks/results/2026-11-26-ec-read-planner/sweep.csv)

| Steady mixed workload | Baseline | Integrated SDK |
|---|---:|---:|
| 4 KiB P50 / P99, ms | 1.24 / 3.92 | 1.25 / 3.86 |
| Aggregate verified MiB/s | 136.85 | 137.36 |
| Client process CPU, ms per MiB | 1.353 | 1.354 |

## Correctness checks

The complete Clang/libc++ unit binary passed all 70 cases. The cluster-backed Blob test verified an unaligned asynchronous read with one stopped data disk and an SDK limit of one in-flight RPC, including the destination guards and observed peak concurrency. It also checked recovery across the boundary between formal EC and a protected UAW tail, and zero valid bytes on failure beyond the EC parity budget. The Chunk Client tests rejected an old UID and detected a CRC error in the final scatter segment. A separate ASan/UBSan run exercised 100,000 deterministic random combinations of geometry, offset, eligible columns and scheduling limits. [Planner cases](../../../tests/ut/blob_read_planner_test.cc) · [Blob cluster cases](../../../tests/ut/blob_cluster_test.cc) · [Transport checks](../../../tests/ut/client_runtime_test.cc)

SDK chaos passed three runs of 120 trials with seeds 271126 through 271128 and exercised all twelve SDK injection sites. Cluster chaos with seed 271126 passed all thirteen configured faults across the three layouts and reopened the earlier Blobs to verify their data. It used real SDK, RS, MS, MySQL and seven CS processes. Each fault was exercised once in this cluster campaign. [Chaos harness](../../../tests/chaos/cluster_chaos.py)

## Reproduction

Build the benchmark with `KYTE_BUILD_BENCHMARKS=ON` and `KYTE_ENABLE_FAULT_INJECTION=OFF`. Use a disposable cluster with at least fourteen eligible disks for the listed layouts. The comparison mode retains a named 4 MiB Blob so successive SDKs can use identical placement. The mixed-only mode retains a named 16 MiB Blob for the same purpose. Sweep mode creates and deletes a new 16 MiB Blob for each invocation. The benchmark checks every returned byte. Process CPU per MiB includes the verifier, SDK threads and driver. Throughput includes verification, and per-request wall latency ends when PRead returns. Direct RPC counts use the SDK's successful direct-extent counter in healthy runs.

Placement membership must be visible to MS before the first writer opens. One initial sweep saw ten eligible nodes while the 8+3 layout required eleven. It returned `Unavailable` during setup and produced zero read samples. The repeated campaign allowed a membership interval after registration.

```sh
cmake --build "$BUILD" --target blob_read_bench
"$BUILD/blob_read_bench" "$RS_HOST_PORT" "$REUSED_PREFIX" --compare aw8+3
"$BUILD/blob_read_bench" "$RS_HOST_PORT" "$REUSED_PREFIX" --compare uaw8+3
"$BUILD/blob_read_bench" "$RS_HOST_PORT" "$REUSED_PREFIX" --compare replica3
"$BUILD/blob_read_bench" "$RS_HOST_PORT" "$UNUSED_BLOB_NAME" --sweep 8 3 512
"$BUILD/blob_read_bench" "$RS_HOST_PORT" "$REUSED_MIXED_BLOB_NAME" --mixed
```
