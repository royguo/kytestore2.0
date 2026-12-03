# Blob read routing and EC read planning

Replica selection, cross-group reads, EC planning and foreground reads during repair. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| 424c7c6, ae50061 and 336a2ec | [fio on one asynchronous Blob handle](#fio-ready-reads) | 2026-12-03 |
| b0c5d75 baseline and planner candidate | [EC read planning by packet size and in-flight bytes](#ec-read-planner) | 2026-11-26 |
| 0dc0c5a routing candidate | [Blob read routing, degraded EC and repair under load](#blob-read-routing) | 2026-11-25 |
| 0dc0c5a baseline and selection candidate | [Blob read distribution and degraded reads](#blob-replica-read-selection) | 2026-11-25 |

<a id="fio-ready-reads"></a>

## fio on one asynchronous Blob handle

On December 3, 2026, fio 3.33 drove the public asynchronous C SDK through real RS, MS and CS processes over loopback. Each CS owned a separate SPDK AIO image on a single ext4 virtio disk. The replicated jobs used one or three copies. EC_AW and EC_UAW used four data units, two parity units and a 512 KiB stripe. EC_UAW also had independent redo Chunks. The fixture used a private PostgreSQL 15 on tmpfs and 64 MiB physical Chunks. It pinned CS processes to CPU pairs, the control plane to CPUs 18–21 and fio to CPUs 22–31 on a 32-vCPU Xeon Platinum 8582C. All measured binaries used Clang 16, libc++ and Release optimization with fault injection disabled.

The baseline was `424c7c6`. Revision `ae50061` accelerated CRC32C. Revision `336a2ec` also used the scatter-read planner for eligible queued PReads. The planner can coalesce contiguous physical bytes straight into separate caller buffers or send independent reads within the existing connection limit. It batches up to 16 ready calls and 4 MiB, with immediate dispatch. Repeated source bytes need one copy to each additional consumer. Aliased output buffers run in FIFO order so a later request cannot overwrite the data observed by an earlier callback. [Implementation](../../src/sdk/blob_handle.h) · [Regression cases](../../tests/ut/blob_cluster_test.cc)

The measurement window ran from 21:13:14 to 22:49:33 China Standard Time. Across native fio, Chunk fio and Blob fio, 269 timed jobs transferred 251.50 GiB in 61.29 measured job-minutes. The 96.31-minute window also included setup, readback, profiling and regression tests. Each binary used for comparison is identified by its SHA-256. [Run summary](samples/fio-paths/verification.json) · [Binaries](samples/fio-paths/binaries.csv)

### Workload and reproduction

Each read comparison reused the same Blob, placement and contents across revisions. fio first wrote CRC-tagged blocks and verified the complete contents. Measured sequential and random reads followed with a one-second ramp and a fixed pseudorandom sequence. The write comparison appended once to each fresh Blob and verified it in a separate reader process. P99 is total fio latency including submission. Throughput counts logical bytes delivered to the application. Each comparison used alternating binary order and exclusive use of the test volume by the campaign. [Per-run Blob samples](samples/fio-paths/blob.csv) · [Direct Chunk and native device measurements](chunkserver-io.md#fio-spdk-aio)

With an operational cluster and the fio operator tools on PATH, the following commands reproduce the one-copy workload shape. Use a new Blob name per write run. The `fio_tool` launcher in revision `424c7c6` also supports the Blob jobs. The measurements used the split operator launchers from the local tool package throughout, with the SDK and Chunk Client selected by revision.

```sh
export KYTE_ROOTSERVER_ENDPOINTS=127.0.0.1:9400
blob_tool create --name fio/ready-reads --capacity 67108864 --layout replica --copies 1
blob_fio --name=fill --thread=1 --filename=fio/ready-reads --rw=write --bs=64k --size=48m \
  --iodepth=8 --verify=crc32c --do_verify=0 --verify_state_save=0
blob_fio --name=verify --thread=1 --filename=fio/ready-reads --rw=read --bs=64k --size=48m \
  --iodepth=8 --verify=crc32c --verify_fatal=1 --verify_state_load=0
blob_fio --name=timed --thread=1 --filename=fio/ready-reads --rw=randread --bs=64k --size=48m \
  --iodepth=8 --norandommap=1 --randrepeat=1 --time_based=1 --ramp_time=1 --runtime=17 --lat_percentiles=1
```

### One copy with the default SDK connection budget

The main binary and the final candidate read the same Blob in two A/B/B/A passes. Each timed job ran for 17 seconds after ramp-up. Values below are the median of four measurements per revision. Increasing the number of ready callers improved random-read throughput within the existing connection budget. The single outstanding request did not benefit from batching.

| One-copy workload | Main → candidate MiB/s | Change | Main → candidate P99 |
|---|---:|---:|---:|
| 4 KiB random, QD8 | 4.58 → 6.14 | +34.1% | 9.18 → 6.78 ms |
| 64 KiB random, QD8 | 56.90 → 70.79 | +24.4% | 11.34 → 8.98 ms |
| 64 KiB sequential, QD8 | 169.07 → 171.96 | +1.7% | 4.01 → 3.90 ms |
| 4 KiB sequential, QD16 | 34.17 → 33.94 | −0.7% | 2.85 → 2.92 ms |
| 4 KiB random, QD1 | 3.40 → 3.26 | −4.3% | 1.75 → 1.80 ms |

In a separate 320-second run per revision, one handle reading 64 KiB random blocks at QD8 sustained **55.47 → 70.56 MiB/s (+27.2%)**. P99 fell from 11.60 to 8.98 ms. The 32 consecutive ten-second windows ranged from 50.08 to 64.63 MiB/s on the baseline and from 66.33 to 75.97 MiB/s on the candidate. [Ten-second windows](samples/fio-paths/sustained.csv)

At QD32, two 20-second runs per revision also compared uniform offsets with a Zipf distribution of exponent 1.3. With the accelerated CRC on both sides and one connection, uniform 4 KiB reads rose from 4.60 to 7.27 MiB/s and P99 fell from 34.60 to 21.89 ms. The hot-offset workload rose from 5.06 to 11.80 MiB/s and P99 fell from 32.64 to 15.66 ms. Concentrated offsets provide more opportunities to share source bytes within a ready batch. [Samples, campaign `hotreads`](samples/fio-paths/blob.csv)

### Varying the number of disk connections

The SDK defaults to one connection per disk. This isolated experiment set its existing `connections_per_disk` option to two in the fio engine and sampled the SDK metrics after each job. Both binaries used the same two-connection engine. Results are medians of two runs per revision in A/B/B/A order. The one-copy Blob stayed on the same CS. The peak physical RPC count confirms whether the queued reads actually reached the disk in parallel.

| One-copy Blob workload | Before → after MiB/s | Before → after P99 | Peak physical RPCs |
|---|---:|---:|---:|
| 4 KiB random, QD16 | 4.85 → 9.23 | 17.43 → 9.04 ms | 1 → 2 |
| 64 KiB random, QD16 | 57.11 → 97.77 | 22.15 → 12.65 ms | 1 → 2 |
| 4 KiB sequential, QD16 | 34.46 → 36.24 | 2.92 → 2.77 ms | 1 → 1–2 |
| 64 KiB sequential, QD8 | 173.88 → 160.76 | 3.90 → 4.27 ms | 1 → 1 |
| 4 KiB random, QD1 | 3.39 → 3.26 | 1.76 → 1.78 ms | 1 → 1 |

An early candidate applied the EC planner's 256 KiB target to contiguous replicated reads. It raised random 64 KiB QD8 throughput from 57.56 to 71.76 MiB/s but lowered the sequential control from 168.86 to 148.60 MiB/s. The retained implementation allows a contiguous replicated batch up to the FIFO's existing 4 MiB limit. Sequential reads in the two-connection experiment issued at most one RPC at a time. The extra connection was useful for independent random offsets. [Per-run samples, campaigns `blobab1` and `blobalanes`](samples/fio-paths/blob.csv)

### Replica and EC reads

Both revisions below used the accelerated CRC and the default of one connection per disk. Each read case ran for 12 seconds after ramp-up, twice per revision, on the same written data. The batch can submit independent offsets before earlier user callbacks run and can share verified bytes across repeated ranges. On EC layouts a single handle can issue reads to several data units at once. The measurements capture these mechanisms together. The 512 KiB EC read already exercised column-level parallelism in the baseline.

| Healthy layout and read | Before → after MiB/s | Before → after P99 |
|---|---:|---:|
| Three copies, 4 KiB random, QD16 | 4.51 → 6.77 | 18.09 → 11.86 ms |
| EC_AW 4+2, 4 KiB random, QD16 | 4.17 → 8.75 | 18.87 → 9.83 ms |
| EC_UAW 4+2, 4 KiB random, QD16 | 4.20 → 8.71 | 20.58 → 9.44 ms |
| EC_AW 4+2, 512 KiB random, QD8 | 150.91 → 154.80 | 30.80 → 33.82 ms |

The one- and three-copy SDKs retain their existing preference for a warm endpoint. EC_UAW reads here targeted a Blob ending on a full stripe. A partial tail with a missing data unit must still validate its published digest during recovery. All CS images shared one virtual device. CPU profiles and throughput on this VM cannot establish performance on independent NVMe drives. [Binary fingerprints](samples/fio-paths/binaries.csv)

### Append controls

Each job appended 16 MiB with fio CRC headers, closed the writer and verified every block through a newly opened reader. All twenty full readbacks passed. These are finite writes, including the first group, with two samples per revision. The results describe burst throughput for this geometry. Full-stripe operations have only 32 observations per run, so their P99 is close to the maximum. The read optimization preserves the Append FIFO and its existing single staging copy for a combined Append.

| Layout and Append | Baseline → both changes MiB/s | Baseline → both changes P99 |
|---|---:|---:|
| One copy, 4 KiB, QD8 | 24.04 → 22.63 | 2.42 → 2.59 ms |
| Three copies, 64 KiB, QD8 | 95.24 → 98.51 | 25.82 → 27.79 ms |
| EC_AW 4+2, 512 KiB, QD4 | 152.88 → 167.91 | 32.57 → 28.97 ms |
| EC_UAW 4+2, 4 KiB, QD8 | 12.16 → 12.97 | 3.72 → 3.77 ms |
| EC_UAW 4+2, 512 KiB, QD4 | 153.97 → 154.07 | 30.87 → 34.93 ms |

A short control had shown 2.61 → 2.34 MiB/s for 4 KiB EC_UAW appends at QD1. A follow-up kept the CRC backend constant, increased each write from 2 to 16 MiB and doubled the repetitions to four per build. EC_UAW achieved 2.71 → 2.71 MiB/s with P99 of 2.33 → 2.36 ms. Three copies achieved 2.80 → 2.87 MiB/s with P99 of 2.24 ms on both builds. All sixteen additional Blobs passed full readback. [Samples, campaign `write1uaw`](samples/fio-paths/blob.csv)

### Payload copies on the measured paths

An additional A/B/B/A run with the same CRC backend tracked user and system CPU time for the entire fio process and its SDK threads. CPU time covers job open, ramp, transfer and close and is divided by measured useful MiB. Each run used the default one connection per disk and 18 seconds beyond ramp-up. Scatter reception reduced CPU per MiB for sequential reads. Issuing sparse reads earlier increased both random throughput and the client's CPU per MiB. [Samples, campaign `cpureads`](samples/fio-paths/blob.csv)

| One-copy workload, QD8 | fio + SDK CPU ms/MiB, before → after | CS CPU ms/MiB, before → after | MiB/s, before → after |
|---|---:|---:|---:|
| 64 KiB sequential | 0.87 → 0.72 | 4.68 → 4.33 | 157.42 → 173.63 |
| 512 KiB sequential | 0.36 → 0.27 | 5.72 → 5.77 | 176.22 → 176.51 |
| 64 KiB random | 2.53 → 2.66 | 11.14 → 10.85 | 57.67 → 68.45 |

Separate ten-second user-mode CPU profiles of the 64 KiB sequential QD8 client found 120 of 354 samples (33.9%) in named libc copy routines before scatter and 2 of 275 (0.73%) after. Source inspection identifies the eliminated FIFO staging copy. For the 64 KiB random QD16 client the corresponding shares were 0.58% and 0.84%. Its throughput gain comes with more scheduling activity. The percentages are shares of sampled user CPU. They exclude time asleep, kernel copies and compiler-inlined copies. [Profile totals](samples/fio-paths/cpu-summary.csv) · [Top symbols](samples/fio-paths/cpu.csv)

The destination validator took a median 69 ns for 16 ordered buffers and 108 ns for 16 shuffled buffers in five pinned runs. The maximum public MultiPRead of 128 shuffled descriptors took 1.24 µs. The queued-PRead cap is 16. The existing shared validator keeps alias handling consistent at this cost. [Validator samples](samples/fio-paths/range-validation.csv)

| Path | Where bytes move |
|---|---|
| Healthy queued PRead into disjoint buffers | The Client receives TCP bytes into caller iovecs and verifies the frame CRC. The former per-batch payload allocation and SDK-to-caller copy are gone. Kernel TCP transport still moves bytes. [Chunk Client](../../src/client/chunkserver_client.cc) |
| Two callers request overlapping source bytes | The SDK receives their source union once and copies the shared verified bytes into the additional destination. [MultiPRead executor](../../src/sdk/blob_multipread.cc) |
| Several appends combined in one handle | The FIFO copies the borrowed inputs into a single buffer that survives routing, EC encoding and completion of all constituent writes. P99 and throughput above give the controls for a future vectored Append study. [Handle FIFO](../../src/sdk/blob_handle.h) |
| Direct Chunk read through the C library | The fio operator calls the borrowed-buffer API. The separate exact-read entry point stages its result to guarantee that its caller's buffer stays intact on failure. [C contract](../../include/kytestore/c/client.h) |

An independent callback probe queued two reads of `012` and `34`, with the second destination starting at byte one of the first buffer. On the baseline the first callback already saw `034`. On the candidate it saw `012` and the second callback saw `034`. The same condition is now covered by the standard Blob cluster unit suite.

The baseline and candidate exported identical sets of public C symbols from the SDK and Chunk Client shared libraries. The full Clang/libc++ unit suite passed all 73 cases with the PostgreSQL integration and fault injection enabled. SDK chaos passed 32 trials. Four real-cluster trials covered a disk restart, all disks paused, one slow disk and atomic name replacement. Each reopened and verified its earlier data. A separate 90-second mixed run completed 171 workload epochs across three SDK clients using replication, EC_AW and EC_UAW. After restarting MS, returning a disk and slowing another disk, cold reads matched all three client models and reclamation left no unbound work. [Run summary](samples/fio-paths/verification.json)

<a id="ec-read-planner"></a>

## b0c5d75 baseline and planner candidate · EC read planning by packet size and in-flight bytes

Measured on 2026-11-26.

On a healthy 8+3 group with a 512 KiB stripe, the SDK served an aligned 1 MiB PRead with eight 128 KiB direct RPCs. The baseline issued sixteen successive 64 KiB RPCs. In the paired same-Blob experiment, median EC_AW latency fell from 12.16 to 6.48 ms and EC_UAW from 13.64 to 6.43 ms. The replicated control used one RPC in both builds. [Per-round measurements](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-ec-read-planner/foreground.csv)

### Setup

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

### Paired same-Blob reads

The baseline and integrated SDK each opened the same previously written Blob for a layout. Each process warmed the handle with 48 MiB of reads, then ran five rounds of 256 synchronous 4 KiB requests and 64 synchronous 1 MiB requests. The three experiment pairs alternated binary order and rotated layout order. Every PRead verified the length and content against the original data. Verification was outside the individual latency timer. The table shows medians of the fifteen round percentiles for each build, from 28,800 measured requests in total. P99 for a round of 64 large reads is the largest observation in that round. [Measurements, phase `fair`](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-ec-read-planner/foreground.csv)

| Layout | 4 KiB P50 before / after, µs | 4 KiB P99 before / after, µs | 1 MiB P50 before / after, ms | 1 MiB P99 before / after, ms | Direct RPCs per 1 MiB before / after |
|---|---:|---:|---:|---:|---:|
| Three copies | 298 / 275 | 1,050 / 997 | 6.09 / 5.15 | 7.63 / 7.72 | 1 / 1 |
| EC_AW 8+3 | 267 / 262 | 848 / 930 | 12.16 / 6.48 | 16.00 / 8.55 | 16 / 8 |
| EC_UAW 8+3, complete stripes | 277 / 303 | 1,034 / 962 | 13.64 / 6.43 | 17.12 / 9.57 | 16 / 8 |

All three layouts used one RPC per aligned 4 KiB request. The stable changes across the pilot and integrated runs were the EC RPC reduction and the lower 1 MiB EC latency. Small-read and replica-control timings varied with the run and source disk. All fourteen servers shared a backing device. Independent-NVMe scaling needs a separate measurement.

### Selecting a scheduling policy

A packet is one data column's contribution to one stripe. The planner coalesces adjacent packets of the same physical Chunk and receives their bytes directly into the caller's scattered destinations. The input policy specifies a per-column size target, a concurrency count and a concurrent direct-byte target. It combines these limits with actual geometry, the request's offset and length, eligible columns, and the group and UAW protection boundaries. A single natural packet can exceed the byte target. A short read touching two packets requests only their overlaps. [Planner](../../src/sdk/blob_read_planner.h) · [Executor](../../src/sdk/blob_read_columns.cc)

The tuning run used three shuffled passes over eight fixed policies on EC_AW 8+3 with a 512 KiB stripe. Each SDK wrote and verified a fresh 16 MiB Blob. Its placement, warm-up, working set and read order differ from the same-Blob experiment above. Compare timings within each experiment. The mixed phase used three handles issuing continuous 4 MiB reads and one handle issuing 1,024 random-position 4 KiB probes. The throughput column includes verified bytes from all four handles. The small-read P99 column covers the probes. Each entry is the median of three runs. [Size and concurrency sweep](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-ec-read-planner/sweep.csv)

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

An additional three alternating pairs kept the 256 KiB per-column target and compared fixed concurrency of four with a 512 KiB concurrent direct-byte target. The byte-aware policy retained four-way concurrency for 128 KiB column reads and reduced it to two for 256 KiB reads. Mixed small-read P99 fell from 45.51 to 24.24 ms. Aggregate throughput moved from 148.81 to 145.53 MiB/s. This comparison isolates the effect of scheduling policy between two coalescing implementations. The integrated SDK also completed the full size sweep with 4+2 and a 64 KiB stripe and with 2+1 and a 2 MiB stripe. A healthy aligned 1 MiB read issued four 256 KiB RPCs and one 1 MiB RPC respectively. [Paired and additional geometry results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-ec-read-planner/sweep.csv)

### Concurrent scans of one group

Three additional passes rotated the baseline, the byte-window-only SDK and the integrated SDK. In the last implementation a table of 256 counters (1 KiB on this build) estimates the number of concurrent multi-packet scans sharing a group in one SDK. A competing scan falls back to single natural packets at the next planning boundary. Each handle can continue submitting work while other handles wait for independent disks. Single-packet reads bypass the counters. [Group activity](../../src/sdk/blob_read_activity.h)

| Workload | Baseline | Byte window only | With group activity |
|---|---:|---:|---:|
| QD1 4 MiB P50, ms | 52.05 | 28.30 | 26.78 |
| QD1 4 MiB, MiB/s | 76.12 | 154.22 | 164.51 |
| QD1 16 MiB P50, ms | 198.80 | 107.18 | 107.03 |
| QD1 16 MiB, MiB/s | 78.93 | 132.30 | 139.61 |
| First 1,024 mixed probes, 4 KiB P99, ms | 2.60 | 24.43 | 4.53 |
| First 1,024 mixed probes, total MiB/s | 206.98 | 148.38 | 124.58 |

The short mixed phase started immediately after the size sweep. The group-activity input recovered much of the small-read latency, and this transition still showed a throughput regression against the baseline. Large-read latency and aggregate mixed throughput measure different consequences of the policy. [Size-sweep measurements, phase `fairbulk`](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-ec-read-planner/sweep.csv)

A separate steady-state experiment ran only the mixed workload against one reused 16 MiB Blob and identical CS placement. All four handles warmed together for three seconds, then each process timed 8,192 small probes while three scans continued. Three alternating pairs produced 49,152 timed probes and verified all bulk reads. The short-transition throughput gap did not persist in this steady workload. These measurements do not attribute the transition cost to a specific SDK, server or device stage. [Steady mixed measurements, phase `steady`](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-ec-read-planner/sweep.csv)

| Steady mixed workload | Baseline | Integrated SDK |
|---|---:|---:|
| 4 KiB P50 / P99, ms | 1.24 / 3.92 | 1.25 / 3.86 |
| Aggregate verified MiB/s | 136.85 | 137.36 |
| Client process CPU, ms per MiB | 1.353 | 1.354 |

### Correctness checks

The complete Clang/libc++ unit binary passed all 70 cases. The cluster-backed Blob test verified an unaligned asynchronous read with one stopped data disk and an SDK limit of one in-flight RPC, including the destination guards and observed peak concurrency. It also checked recovery across the boundary between formal EC and a protected UAW tail, and zero valid bytes on failure beyond the EC parity budget. The Chunk Client tests rejected an old UID and detected a CRC error in the final scatter segment. A separate ASan/UBSan run exercised 100,000 deterministic random combinations of geometry, offset, eligible columns and scheduling limits. [Planner cases](../../tests/ut/blob_read_planner_test.cc) · [Blob cluster cases](../../tests/ut/blob_cluster_test.cc) · [Transport checks](../../tests/ut/client_runtime_test.cc)

SDK chaos passed three runs of 120 trials with seeds 271126 through 271128 and exercised all twelve SDK injection sites. Cluster chaos with seed 271126 passed all thirteen configured faults across the three layouts and reopened the earlier Blobs to verify their data. It used real SDK, RS, MS, MySQL and seven CS processes. Each fault was exercised once in this cluster campaign. [Chaos harness](../../tests/chaos/cluster_chaos.py)

### Reproduction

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

<a id="blob-read-routing"></a>

## 0dc0c5a routing candidate · Blob read routing, degraded EC and repair under load

Measured on 2026-11-25.

### Environment and method

The November 25, 2026 measurements used a Release build of the working tree based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51`, with Clang 16.0.6 and libc++. One x86-64 Linux 5.15 VM ran MySQL 8.4, RS, MS and 14 CS processes over TCP loopback. Each CS had an independent identity and a private 64 MiB SPDK AIO image. All images shared one ext4 virtual block device. The measurements cover software routing, timeouts and latency on that host. [Cluster fixture](../../tests/ut/run_blob_cluster.py)

| Built artifact | SHA-256 |
|---|---|
| `libkytestore_sdk.so` | `031a19b8f08303534b0ea43ac211739e2d17cb233a593291aee644963a610ad1` |
| `libkytestore_client.so` | `50c787f97f2c5ebfe0781d0c2f67228e73361a4d50b33721eb4d4c1cefc08310` |
| `kytestore_chunkserver` | `19fdd056b0a1aa7f64201f696172aa9e368f085b1f08389beee2c11d45f4737d` |
| `kytestore_metaserver` | `b9ee88dfe3b68ef5c2f623ccdb8d616d002e5f7cc08f63172949299b5715aadd` |
| `kytestore_rootserver` | `b185df28b8de4c353f751868444a4ce6eac03ff4320297bca18a2253cdff4d55` |

The SDK wrote and closed 384 KiB in three 128 KiB replicated groups with the same three target disks. Eight independent SDK instances each opened a reader. Cold latency covers the first 4 KiB `PRead` after Open. After twelve additional warm-up reads per handle, each caller issued one synchronous request at a time. Every successful read had to match the original bytes. Per-disk deltas come from `kytestore_chunkserver_requests_total{operation="read"}` at the boundaries of each workload. The eight callers repeated the workload twice. [Previous baseline and prototype](#blob-replica-read-selection)

For EC AW the fixture wrote and closed a 256 KiB Blob with 4 data units, 2 parity units and 16 KiB stripes. After a successful read it paused the process serving data column zero throughout a second read. That request crossed sixteen stripes under one three-second deadline. It compared the entire result with the input, resumed the process and read it again. The cluster correctness test also exercises two stalled units and UAW tail verification. [Live SDK tests](../../tests/ut/blob_cluster_test.cc)

### SDK reads

The routing run took place at 17:23–17:24 UTC+08. All 49,152 counted CS reads went to the three published disks. The other eleven disks received zero. Each single-group read issued one CS Read RPC and each cross-group read issued two. These are application-protocol counters at the CS entrance. Device command counts require separate instrumentation.

| Workload | Round | SDK calls | CS reads by slot 0 / 1 / 2 | SDK p50 / p99 (µs) | Round elapsed (ms) |
|---|---:|---:|---|---|---:|
| 4 KiB hot range | 1 | 12,288 | 4,096 / 4,096 / 4,096 | 473 / 1,000 | 767.5 |
| 4 KiB hot range | 2 | 12,288 | 4,096 / 4,096 / 4,096 | 492 / 1,224 | 849.7 |
| 8 KiB across a group boundary | 1 | 6,144 | 4,096 / 4,096 / 4,096 | 935 / 2,004 | 884.5 |
| 8 KiB across a group boundary | 2 | 6,144 | 4,096 / 4,096 / 4,096 | 865 / 1,682 | 744.4 |

The first 4 KiB read on each fresh SDK had a median of 844 µs in round one and 1,331 µs in round two. The maxima across eight callers were 1,752 and 1,865 µs. With EC data column zero paused, both 256 KiB reads matched all 262,144 bytes. They took 1,553 and 1,539 ms. The first direct attempt can consume half the public deadline before reconstruction begins. Remembering the stalled disk prevents later stripes in this request from spending that allowance again. The earlier baseline reached the three-second deadline in both of its trials. [Historical baseline](#blob-replica-read-selection)

#### Consecutive requests during one disk stall

At 17:34 UTC+08 a fresh cluster used the same five binaries and the same SPDK AIO setup. For each layout, the SDK wrote and closed one Blob, opened one read handle and warmed it with three reads. With the CS for slot zero paused throughout, the same handle issued consecutive 4 KiB reads at offset zero, each with a three-second deadline. Every call returned all 4,096 original bytes. The fixture resumed that CS after the final timed call and verified the range again.

| Layout and contents | Latency of consecutive calls in order (ms) | Observed fallback |
|---|---|---|
| Three replicas, 16 KiB | 1,501.508 / 0.783 / 0.547 / 1,501.016 / 0.433 / 0.187 | Two calls used another copy after the first choice stalled. |
| EC AW 4+2, one full 16 KiB stripe | 1,501.040 / 1,501.549 / 1,501.330 | All three calls reconstructed from formal shards. |
| EC UAW 4+2, 7,907 bytes of a 16 KiB stripe | 1,502.082 / 1,502.123 / 1,501.770 | All three calls reconstructed with the published tail proof. |

The SDK reported two alternate-copy reads, three full-stripe reconstructions, three tail reconstructions and zero map refreshes. In that build each public `PRead` started a new failure record. A repeated EC read at the same offset therefore tried its mapped data column again while that process was still paused. [Per-request lifetime](../../src/sdk/blob_io.cc) · [Source selection](../../src/sdk/blob_reader.cc)

#### Per-source timeout and cooldown shared by readers

At 18:13 UTC+08 the same host and cluster fixture ran a second comparison on the working tree based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51`. The SHA-256 digests were `a30b86d1eada3e168c8680dcce61ffc642e6d3f9615d9074a7a36f0bcc160922` for `libkytestore_sdk.so.9` and `e378d5db0bbff02476279672a0837f488e98bd89041a80c8d95ee2c9397a11dc` for the CS. The Chunk Client, MS and RS had the digests in the environment table above.

Each layout and timeout combination used a fresh SDK, a three-second public deadline, a five-second cooldown and two open read handles. The first handle warmed up with three reads. The fixture then paused the first disk, read the same 4 KiB at offset zero, switched to the second handle halfway through the timed sequence, and resumed the disk after the final call. Every one of the 24 timed calls returned the full original bytes. No timed call refreshed the MS map. The times include SDK scheduling, source RPCs and any EC reconstruction.

| Layout | Default 500 ms source limit, consecutive calls (ms) | Configured 125 ms source limit, consecutive calls (ms) |
|---|---|---|
| Three replicas, 16 KiB | 501.854 / 0.435 / 0.914 / 0.209 / 0.935 / 0.995 | 126.373 / 0.531 / 0.615 / 0.432 / 0.471 / 0.214 |
| EC AW 4+2, full 16 KiB stripe | 501.652 / 0.818 / 1.488 | 126.495 / 1.187 / 1.009 |
| EC UAW 4+2, 7,907 bytes of a 16 KiB stripe | 501.097 / 0.458 / 0.315 | 126.169 / 0.876 / 0.986 |

Replica rotation reached the paused disk once per trial. Each EC layout encountered it on the first call. Later calls, including those on the second handle, avoided the stall. The SDK recorded cooldown skips in every trial, including skips by the second handle. The counters include one verification read immediately after resume. These are individual observations from a virtual block device. The sample establishes when fallback occurred and verifies the returned bytes. It does not estimate production SSD latency percentiles. [Cluster coverage](../../tests/ut/blob_cluster_test.cc) · [SDK timeout options](../publish/sdk.md#read-routing)

A separate SPDK AIO run configured 1 MiB/s in each direction. It accepted a 256 KiB Append, refused the next Append with a bandwidth-specific Busy, then served a 256 KiB Read and refused the next Read. Live changes to -1 and zero removed the respective limits and the retry produced the expected bytes at the original offset. With a 1-QPS write limit, the rejected Append left its offset reusable and reads continued. While a foreground permit was occupied, the scrubber checked 2,972 pages. Three pinned donor connections charged 6,303,744 bytes in 1.6213 seconds under a separate 4 MiB/s repair limit. [RPC admission tests](../../tests/ut/photon_admission_test.cc) · [SPDK AIO reliability fixture](../../tests/chaos/aio.py)

A deterministic controller test offered one 4 KiB read and one 4 KiB write every two microseconds for one simulated second. It admitted 1,612,218,368 read bytes and 524,808,192 write bytes with the default limits. Each direction stayed within its nominal byte rate plus its initial one-millisecond credit. These figures exercise the admission algorithm independently of device speed. [Rate test](../../tests/ut/admission_test.cc)

### Concurrent repair

Within the 14-CS fixture, a single SDK reader repeatedly read the same 4 KiB range. Its idle p50/p99 was 372/1,032 µs across 2,048 calls. During the replacement of another 128 KiB unit in the same placement, p50/p99 was 287/777 µs across 590 calls. This short window includes setup and publication. The sustained target measurements below give the more relevant latency comparison.

At 17:24 UTC+08 two real CS processes on different virtual CPUs shared the same SPDK AIO backing device. The target ran a synchronous 4 KiB Chunk read workload at queue depth one while replacing a sealed unit. It used 256-page copy windows and a separate 8 MiB/s process budget for repair I/O. The fixture checked copied bytes, reopened the target after process death and checked the installed data again. Logical throughput is the verified replacement size divided by repair time. Receive, local writes and verification consume separate repair credits. [Repair benchmark](../../tests/benchmarks/replica_repair.py)

| Sealed repair | Repair time | Logical throughput | Foreground idle calls / p50 / p99 (µs) | Foreground calls during repair / p50 / p99 (µs) |
|---|---:|---:|---|---|
| Replica, 8 MiB + 19 B | 2.999 s | 2.67 MiB/s | 866 / 358 / 1,019 | 4,854 / 617 / 1,245 |
| EC 6+3, 2 MiB + 19 B output, six input shards | 1.988 s | 1.01 MiB/s | 555 / 589 / 1,121 | 3,231 / 593 / 1,324 |

The target's foreground p99 increased by 226 µs for replica repair and 203 µs for EC repair in this run. The SDK rotation and two-process repair workloads measure different scopes. The latter includes sustained physical I/O on the same target as the foreground reader.

A separate donor test set a 4 MiB/s process limit. Three concurrent pinned sessions read 1 MiB each. The donor served correct bytes, charged 6,303,744 bytes for reads and sends, and took 1.6216 s. The measured charge fits the configured rate times the measurement interval plus the one-quantum burst of 256 KiB. The same run checked live changes to the rate, successful installation after restart and continued scrubbing while the foreground admission permit was occupied. [Budget test](../../tests/chaos/replica_faults.py) · [Token bucket](../../src/chunkserver/repair_bandwidth.cc)

A repeat at 17:34 UTC+08 held the only foreground permit with an incomplete Append. An ordinary GetInfo returned `Busy`, a pinned repair read returned the expected page and the scrubber checked 3,124 pages during that interval. The three-connection donor check charged 6,303,744 bytes in 1.6193 s, or 3.71 MiB/s. The ordinary SDK reads used to reconstruct a foreground EC request take the standard CS admission path. [CS request admission](../../src/transport/photon_chunk_server.cc) · [SDK shard reads](../../src/sdk/blob_reader.cc)

Run the sustained repair measurement with a Release build and a disposable data directory on a filesystem that supports direct I/O.

```sh
python3 tests/benchmarks/replica_repair.py --build-dir "$BUILD_DIR" \
  --data-dir "$SCRATCH_DIR" --output "$SCRATCH_DIR/repair-load.json" \
  --mib 8 --ec-mib 2 --rounds 1 --window-pages 256 --io-mib-per-second 8 --foreground read
```

#### Disk connection reuse across handles

At 18:47 and 18:52 UTC+08 the same Clang/libc++ toolchain and 14-disk SPDK AIO fixture tested SDK affinity on a working tree based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51`. Each run used a fresh cluster. The writer closed a 4 KiB Blob with three replicas. Sixty fresh SDK instances then opened two read handles each. Each instance alternated eight synchronous 4 KiB reads between its handles, verified every byte and closed both handles before the next instance started.

| Time (UTC+08) | SDK instances | Read handles | PReads | New CS connections | Instances per replica in placement order |
|---|---:|---:|---:|---:|---|
| 18:47 | 60 | 120 | 480 | 60 | 18 / 19 / 23 |
| 18:52 | 60 | 120 | 480 | 60 | 17 / 25 / 18 |

For each instance the driver compared the SDK disk-connection counter with the change in connected TCP sockets to the three placement endpoints using `getpeername`. Every instance added exactly one socket. The counts describe placement and connection reuse for these two runs. This experiment measured routing and socket reuse. The cluster UT additionally checks connection sharing on concurrent cold reads. [Regression tests](../../tests/ut/blob_cluster_test.cc)

| Artifact in the 18:47 run | SHA-256 |
|---|---|
| `libkytestore_sdk.so.10` | `9fa33d02bf536f70ecde2c19af5d3f6156eccdb7c2269b2f626cfc5f387f2c20` |
| `libkytestore_client.so.7` | `50c787f97f2c5ebfe0781d0c2f67228e73361a4d50b33721eb4d4c1cefc08310` |
| `kytestore_chunkserver` | `278fc6ececa28a5b4bea3951cdd2ea37eddbaeb342968dba4ea299dacf30db30` |
| `kytestore_metaserver` | `fa3a1c1821798023756c42b7784930702cfc070775954cf951fd0f226351420b` |
| `kytestore_rootserver` | `b185df28b8de4c353f751868444a4ce6eac03ff4320297bca18a2253cdff4d55` |

The 18:52 run used the final SDK (`724084e955d4735c6b9c01e66a8247f5280b8119d886c002ee52e3bbd822b7b7`) and CS (`2d727fb832cea129c8bbc3d35edcf0b6317973bfc425dc0dc32b0a736cf5f30f`). Both runs used the same Chunk Client, MS and RS binaries.

<a id="blob-replica-read-selection"></a>

## 0dc0c5a baseline and selection candidate · Blob read distribution and degraded reads

Measured on 2026-11-25.

On November 25, 2026, eight independent SDK instances in one process read the same three-copy Blob. Across the two workloads and two rounds, the current SDK sent all 49,152 Chunk reads to one disk. An experimental SDK divided the same requests equally among the three eligible disks. In a separate EC test, remembering a timed-out disk for the duration of one `PRead` let the SDK reconstruct a 256 KiB range before its deadline.

### Setup

- The baseline used the working tree based on `0dc0c5a3c6d1`, including configurable replication. The Git blob IDs for `blob_reader.cc`, `blob_io.cc` and `blob_read_map.cc` began with `9308b5c5`, `345e6c03` and `ffb0e50c`, respectively. Both SDKs used Clang 16.0.6, libc++ and a release build.
- One x86-64 Linux host ran one RS, one MS, MySQL 8.4.13 and 14 ChunkServer processes on loopback. Each CS had its own node identity and private 64 MiB SPDK AIO image on the same ext4 virtual block device. The two SDKs used the same live services, data, mappings and disks throughout each alternating pair. The experiment measured software routing and caller latency on this host. Independent SSD bandwidth requires a separate measurement. [Cluster fixture](../../tests/ut/run_blob_cluster.py)
- The prototype changed SDK read selection. For replicated ranges, a relaxed process-local counter advanced through the set bits of the group's eligible-slot mask. It issued one read to the selected copy and retained the UID check on secondary copies. For EC it remembered a primary timeout for the current group until that `PRead` ended. The CS binaries, wire format, metadata and three-second public deadline were identical in both runs. [Range mapping](../../src/common/blob_read_map.cc) · [Read and reconstruction](../../src/sdk/blob_reader.cc)

### Healthy three-copy reads

The writer appended 384 KiB of deterministic data and closed the Blob. The test verified three consecutive 128 KiB groups. Each group had copies on the same three disks. Eight callers opened independent read handles and performed twelve warm-up reads each. Each caller issued one synchronous request at a time. The execution order was baseline, prototype, baseline, prototype. Each successful call had to return the full requested length and match the original bytes.

| Workload per round | Application calls | Chunk reads | Baseline reads by slot 0 / 1 / 2 | Prototype reads by slot 0 / 1 / 2 |
|---|---:|---:|---|---|
| Repeated 4 KiB at offset zero | 12,288 | 12,288 | 12,288 / 0 / 0 | 4,096 / 4,096 / 4,096 |
| 8 KiB straddling a group boundary, alternating the two boundaries | 6,144 | 12,288 | 12,288 / 0 / 0 | 4,096 / 4,096 / 4,096 |

Both rounds gave the same counts. Measurements are per-disk deltas of `kytestore_chunkserver_requests_total{operation="read"}` between completed metrics snapshots. The eleven disks outside the published placement received zero reads. Each cross-group request generated one RPC per group in both builds. [CS counter](../../src/service/metrics_encoder.cc)

| Workload | Round | Baseline elapsed (ms) | Prototype elapsed (ms) | Baseline p50 / p99 (µs) | Prototype p50 / p99 (µs) |
|---|---:|---:|---:|---|---|
| 4 KiB hot range | 1 | 971.7 | 786.5 | 604 / 1,054 | 476 / 970 |
| 4 KiB hot range | 2 | 905.9 | 783.7 | 543 / 1,033 | 464 / 1,049 |
| 8 KiB across groups | 1 | 855.2 | 794.0 | 1,052 / 1,747 | 912 / 1,684 |
| 8 KiB across groups | 2 | 937.9 | 659.0 | 1,117 / 1,981 | 809 / 1,440 |

Elapsed time covers the complete workload with eight callers. Percentiles cover individual SDK calls. The hot-range median improved in both rounds. Its p99 improved in the first round and increased by 16 µs in the second. In a short preliminary run with one warm-up read per handle, the first rotated batch reached a p99 of 22.0 ms. The steady runs above exercised all three replica routes during warm-up. These measurements leave cold connection costs and sustained independent-disk throughput open.

### EC with a stalled data disk

The writer appended 256 KiB to a 4+2 EC AW group with 16 KiB stripes and closed it. A read-only handle verified the range with all units present. The fixture paused the CS serving data column zero and kept it paused for the entire request. Five formal units remained responsive. The request crossed sixteen stripes. The fixture resumed the CS after each attempt and verified the complete range again.

| SDK | Public result, rounds 1 / 2 | Returned bytes, each round | Elapsed (ms), rounds 1 / 2 |
|---|---|---:|---|
| Baseline | `IoTimeout` / `IoTimeout` | 0 | 3,000 / 3,000 |
| Prototype | `OK` / `OK`, full byte comparison passed | 262,144 | 1,541 / 1,542 |

The baseline reserved half the remaining deadline for the direct data unit each time the range revisited that column. The prototype paid the first timeout once, then used the remaining units. A separate baseline probe with the same geometry read 97 bytes correctly in 1,501 ms during the stall. A short degraded read and a whole-range degraded read therefore exercise different deadline behavior. [SDK read loop](../../src/sdk/blob_io.cc) · [Per-unit deadlines](../../src/sdk/blob_reader.cc)

### Implications for routing

The read map already identifies each logical group, its eligible slots and their local UIDs. A replicated range can choose any eligible full copy. A normal EC read maps to a particular data column. Other data columns, parity and UAW redo contribute to reconstruction according to the layout and published tail proof. A request crossing a group boundary must locate each range independently. Matching payload bytes in two distinct groups do not establish interchangeable ownership. [Read map types](../../include/kyte/meta/types.h)

A production replica selector can start each handle at a dispersed position and rotate on successive reads, including repeats of the same offset. A per-request set of stalled targets can suppress repeated waits. A donor UID mismatch can trigger one map refresh from MS under the original deadline. These decisions can stay in the SDK and preserve the single-RPC healthy path for each contiguous replicated extent. The experiment measured replica selection and timeout suppression. Parallel scheduling of distinct group extents and completing EC recovery as soon as sufficient verified donors arrive are separate optimizations.
