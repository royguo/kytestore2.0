# ChunkServer repair and scrub

Source reads, verified replacement, lifecycle changes, inspection and foreground interference. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| c32eb6d working tree | [Sealed replica repair with recorded page damage](#sealed-page-repair) | 2026-11-22 |
| 77668dd4, f22d1741 and 8d22d3e3 | [Foreground contention during scrub](#scrub-contention) | 2026-11-21 |
| 9b64a11 working tree | [Internal Client reads of a 128 MiB sealed Chunk](#internal-replica-read) | 2026-11-20 |
| f074ffde | [End-to-end repair performance with the V12 lifecycle](#lifecycle-v12) | 2026-11-20 |
| 76ca08d and b8e7c9ca builds | [Page repair and whole-Chunk replacement across two ChunkServers](#replica-repair) | 2026-11-20 |
| e03671ae and follow-up builds | [Single-node ChunkServer chaos runs and repair performance](#replica-soak) | 2026-11-20 |

<a id="sealed-page-repair"></a>

## c32eb6d working tree · Sealed replica repair with recorded page damage

Measured on 2026-11-22.

Measured on 2026-11-22 from 00:56:39 to 00:57:17 Beijing time. The Release build used `feature/chunk-repair` at `c32eb6dec2918b7ddd70f8cf12720ae9da889d92` plus the working-tree changes that retired the byte-overwrite RPC and required local CRC evidence for in-place repair. SPDK was enabled and fault injection was disabled. The raw record includes the command, source status and SHA-256 fingerprints of the server, Client library and test driver. [Run record](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-scoped-repair/repair.json)

The source and target ran on CPUs 8 and 9 with separate SPDK AIO direct-I/O images on `/data00` (ext4, `/dev/vdb`, Linux 5.15.120.bsk.3-amd64) and communicated over loopback TCP. The target repair budget was 128 MiB/s and the transfer window was 1,024 pages. The harness sealed each target, changed the CRC of selected physical pages offline, restarted it and issued reads to record the damage. A separate chaos run shared the filesystem during this measurement. [Benchmark implementation](../../tests/benchmarks/replica_repair.py)

| Source and round | One 4,082-byte page (ms) | Whole repair (s) | Whole logical MiB/s | Foreground 4 KiB Append P99, alone / during whole repair (ms) |
|---|---:|---:|---:|---:|
| Replica, 1 | 4.75 | 4.608 | 27.78 | 0.945 / 1.553 |
| Replica, 2 | 5.90 | 4.826 | 26.52 | 0.920 / 3.635 |
| EC(6,3), 1 | 7.00 | 1.131 | 7.07 | No foreground workload |
| EC(6,3), 2 | 6.80 | 1.135 | 7.05 | No foreground workload |

The mirror workload repaired one recorded page, verified its two healthy neighbors, then replaced a 128 MiB + 19 B replica and verified the contents after restart. Foreground traffic appended to a separate Chunk at QD1. The EC workload reconstructed an 8 MiB + 19 B shard from six sealed shards. Throughput uses the number of reconstructed user bytes divided by the whole-repair RPC duration. These two rounds measure the current implementation under shared-disk load. [Repair contract](../publish/replica-repair.md)

<a id="scrub-contention"></a>

## 77668dd4, f22d1741 and 8d22d3e3 · Foreground contention during scrub

Measured on 2026-11-21.

From Beijing Time 2026-11-21 00:16:02 to 00:23:23, three revisions were measured on the same host in sequence. Each revision alternated between turning off and turning on background inspection within the same process. A set of warm-up tests and five sets of formal comparisons were conducted, with each run lasting 4 seconds.

### Environment and workload

Branch `feature/chunk-repair`. All three revised workspaces were in a clean state during measurement. The Release build enabled Photon and SPDK, with coverage and fault injection disabled. Intel Xeon Platinum 8582C, single NUMA, 32 vCPU. Kernel `Linux-5.15.120.bsk.3-amd64-x86_64-with-glibc2.36`. The service owner is bound to CPU 8, while clients are allowed to run on CPUs 10–15.

The storage medium is an ext4 virtual block device /dev/vdb located at /data00. SPDK AIO uses a separate 256 MiB image for each revision. During testing, the O_DIRECT flag of the image write FD is checked. 32 MiB Sealed Chunks are used as cold data. Two local TCP connections perform 4 KiB Read and Append operations on individual Chunks, with QD=1 for each operation. Read requests are checked individually, and the data that has been confirmed for this round is fully read back after timing. Append operations are confirmed when the IO is completed. The periodic chunk_meta_checkpoint is disabled, with metrics sampled every second, and RPC timeouts set to 5 seconds. The shared budget is 128 MiB/s, and the inspection configuration is to process up to 32 pages every 10 ms.

### Result

Each column represents the median of the respective metrics over five rounds. P99 is the single delay observed by the client, measured in ms. The total IOPS is the sum of the successful operations for two connections in the same round divided by the duration. Each revision only compares its own pair of switch results.

| Inspection settings and source | Total IOPS, off → on | Read P99, off → on | Append P99, off → on | Actual scans during foreground load |
|---|---:|---:|---:|---:|
| Only check queues and admission remaining [`77668dd4`](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-21-repair-scrub/queue-headroom.json) | 2,847 → 3,074 (+8.0%) | 1.311 → 1.473 (+12.4%) | 1.332 → 1.478 (+11.0%) | 11.37 MiB/s |
| Add the current in-transit inspection [`f22d1741`](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-21-repair-scrub/instant-idle.json) | 3,109 → 2,896 (-6.9%) | 1.325 → 1.474 (+11.2%) | 1.287 → 1.487 (+15.5%) | 9.53 MiB/s |
| Waiting for a complete idle period [`8d22d3e3`](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-21-repair-scrub/quiet-interval.json) | 3,191 → 3,194 (+0.1%) | 1.281 → 1.361 (+6.2%) | 1.280 → 1.296 (+1.3%) | 0.00 MiB/s |

The final revision `8d22d3e38d27a246a11a0df970c24039b5061c4a` scanned **0 pages** during the five rounds of continuous load testing, freeing up **1,970 times**. After stopping the foreground load, another 5,824 pages were scanned within 2.001 seconds, resulting in a rate of **11.37 MiB/s**. The throughput includes data pages. Header and footer checks are charged separately. New requests may continue after the previous idle period, and already submitted IO requests will still occupy resources. The samples from these five rounds of testing are used for comparison, and no upper bound for end latency can be guaranteed for any specific device or load.

### Reproduction records

The final Release Server SHA-256 value is `2e59026313d8822b1f3c2b1d0e86c3dfbb73a084f630b4148b464028fdbd9155`. The Client dynamic library is `bb7dc986f4a3efb850641c2d257942a4f1e8b7b5b24fa813b2861cbba167249f`. The number of operations, actual time taken, P50, P99, maximum value, version, product fingerprint, and Beijing time can be verified in the original JSON format in the above table.

When the following command is executed, RELEASE points to the same submitted RELEASE build directory, DATA points to an independent temporary directory under /data00, and OUT points to a report directory that does not yet exist.

```sh
taskset -c 8-15 python3 tests/benchmarks/run.py chunkserver --mode scrub \
  --backend spdk-aio --build-dir "$RELEASE" --data-dir "$DATA" \
  --warmup 1 --trials 5 --output "$OUT"
```

[UT and dual-process Release acceptance tests](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-21-repair-scrub/acceptance.json) · [Commands and product fingerprints from two rounds of SPDK AIO failure experiments](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-21-repair-scrub/chaos-manifest.json)

<a id="internal-replica-read"></a>

## 9b64a11 working tree · Internal Client reads of a 128 MiB sealed Chunk

Measured on 2026-11-20.

2026-11-20 17:58:01–17:58:15 (Beijing time). Measurements were conducted to assess the throughput of reading the same Chunk from the source end by window, as well as the integrity of the returned data. Both the client and server used the `main` workspace code. The baseline submission was `9b64a11bd64728d18d545a1071ff3d5257b6014b`, including changes to the local layout v7. The server was running Release, with Photon, SPDK, and jemalloc enabled, and fault injection was disabled. The SHA-256 hashes of the server, actual running clients, and the linked RPC library can be found in [Raw records](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-20-internal-replica-read.json).

The three rounds of regression for the V12 lifecycle and bug fixes can be found in [V12 performance records](#lifecycle-v12).

New round of chaos engineering coverage for ID reconstruction, recycling of old spdk blobs, and EC input versions. Includes 128 MiB of isolated running and disk contention data with fixes.[single-node chaos and repair performance](#replica-soak)

Today, there are additional complete fixes for end-to-end compatibility, including page fixes, block replacements, EC(6,3), and foreground latency improvements.[Performance Fix Report](#replica-repair)

### Method

The test ran inside a KVM guest (Xeon Platinum 8582C, Linux 5.15.120), with the server on CPU 0 and the client on CPU 1. It read the same Chunk over loopback TCP. The `/data00` mount was ext4 on `/dev/vdb`. Each run used a separate 320 MiB SPDK AIO image, and startup checked `O_DIRECT` on its write descriptor. The request timeout was 30 seconds and periodic chunk meta checkpoints were disabled. Initial formatting logged one wait for a metadata callback. Measurements began after the listener was ready. [AIO startup and validation](../../tests/chaos/aio.py)

Create a Chunk with a capacity of 128 MiB and thin allocation. Append pseudo-random data in continuous 4 MiB increments, then seal the Chunk and verify the EOF. For each window, use `InternalChunkClient::Read` to return the string, and use the underlying `ChunkServerClient::ReadInto` read call to reuse the buffer for the caller. Each combination reads the entire chunk three times. The two APIs alternate in order, with QD set to 1. There is no other foreground traffic during this period. No additional cache clearing is performed after the data is written. The throughput in the table only accumulates the wall clock time of each RPC call. Each return is followed by a byte-by-byte verification of the original input.

### Result

| Logical window | RPCs per run | Median Read throughput (MiB/s) | Median ReadInto throughput (MiB/s) |
|---|---:|---:|---:|
| 4 MiB | 32 | 182.2 | 182.2 |
| 16 MiB | 8 | 182.0 | 182.5 |
| 64 MiB | 2 | 174.5 | 192.3 |

18 full reads resulted in a total of 2,304 MiB checked. All checks were consistent, and no retries occurred during the reading process. Additionally, 64 MiB + 1 B were requested from `InternalChunkClient::Read`, but the response was `request_too_large`". The throughput of 4 MiB and 16 MiB is similar. This timing includes reads from the source disk, TCP responses from the server, and client packet verification. However, delays due to cross-machine networking, writes to the target disk, and concurrent foreground requests still need to be measured separately. [Time per Round, Parameters, and Product Fingerprints](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-20-internal-replica-read.json)

<a id="lifecycle-v12"></a>

## f074ffde · End-to-end repair performance with the V12 lifecycle

Measured on 2026-11-20.

2026-11-20T21:49:43.985168+08:00 to 2026-11-20T21:50:48.969360+08:00. Branch `feature/chunk-repair`. The test submission is `f074ffde25bcd2d85da029b1b0ed9e102ae62b68`. The working tree was clean upon both startup attempts. The compiled Release ChunkServer, C Library, and internal Client were used to repair the issue between two independent processes via TCP loopback. Both devices' spdk blobs are located in the SPDK AIO O_DIRECT image on /data00, with the underlying ext4 guest device /dev/vdb. The source and target are bound to CPUs 0 and 1, respectively.

Each group runs three rounds, with each round copying 128 MiB + 19 B of data. The target window consists of 1,024 physical pages. After completing data readback, topology verification, and journal publishing, the process returns. The foreground continuously performs Read or Append operations of 4 KiB per QD1 on another Chunk, to measure the latency during single-threaded and parallel repair processes. The median values from three rounds are provided in the table. After each round, the process checks the data byte by byte with the independent input, as well as in failed cases when the Trim source lacks an authoritative list. [Verified Running Methods](../../tests/benchmarks/replica_repair.py)

| Foreground | Target repair limit (MiB/s) | Previous whole-Chunk throughput (MiB/s) | Whole-Chunk throughput in this run (MiB/s) | Whole-Chunk time in this run (s) | Single-page repair (ms) | Foreground-only P99 (ms) | P99 during repair (ms) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Read | Unlimited | 70.3 | 70.3 | 1.82 | 2.98 | 0.77 | 3.27 |
| Append | 64 | 28.9 | 28.9 | 4.42 | 3.10 | 1.25 | 1.75 |

During speed-unrestricted repairs, the read P99 for other Chunks on the same disk increased to 4.2 times that of the individual runs. The 64 MiB/s budget is allocated both for target writes and backreads, and the measured 28.9 MiB/s is the verified user data throughput. The two groups use different foreground operations and rate-limiting parameters, so the delay difference cannot be attributed solely to rate limiting.

The baseline has the same frontend configuration and rate-limiting settings as `76ca08d`. The corresponding commit after cleaning the local Git history is `6fde5a6`. During the baseline repair, the P99 times for frontend Read and Append operations were 3.32 and 1.74 ms, respectively. These three measurements are used to check for local regressions. The actual measurement times, the number of samples per round, commands, and the SHA-256 values of the kernel and binary will be retained with the original records.[Read original result](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-lifecycle/read-0.json) · [Append original result](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-lifecycle/append-64.json) · [Previous result](#replica-repair)

<a id="replica-repair"></a>

## 76ca08d and b8e7c9ca builds · Page repair and whole-Chunk replacement across two ChunkServers

Measured on 2026-11-20.

2026-11-20 18:52:30–18:56:17 (Beijing time). Branch `feature/chunk-repair`, submission `b8e7c9cae617796c2a28e593eeac62fb3ca070bd`. When the six groups of performance runs began, the working trees were clean. The release enabled Photon, SPDK, and jemalloc, and fault injection and coverage testing were disabled. Each group's JSON file included the run commands, official service programs used at both ends, the native Client programs that initiated the repair RPC, and the SHA-256 hashes of the foreground C Library.

### Environment and method

- Linux 5.15.120.bsk.3-amd64, KVM, Intel Xeon Platinum 8582C. The source and target processes are bound to CPUs 0 and 1, respectively, and communicate via TCP loopback. Two independent SPDK AIO O_DIRECT images are located at the same `/data00` mount point. The guest device is `/dev/vdb` on ext4. This set of tests detected disk contention and local network overhead. Cross-machine and direct NVMe communication require separate measurement.
- Ordinary replicas create a new thin allocation target and source for each round, writing different pseudo-random data, totaling 128 MiB + 19 B. First, repair an intermediate data page in place, verify the repaired page and its adjacent pages, then perform a block replacement. Before publishing, perform a full read-back. After returning and restarting after a strong kill, the driver compares each byte with the original input.
- During performance timing, disable the scheduled chunk_meta_checkpoint. Independent recovery cases require separate snapshot paths. The target processes 1,024 data pages at a time, with a single window load of 4,179,968 B. Each configuration runs three rounds independently, with another round of 128 MiB EC. RPC timing starts after the native client establishes a connection, covering source location, network reading, writing, synchronization, local readback, and publishing. The target page repair timing also includes establishing a source view and verification. Driver startup and result rechecking occur outside of the timing.
- The foreground load consists of one Chunk on the same target disk, one SDK/C Client connection, QD1, and 4 KiB of data per entry. For Read operations, data is verified at each step. For Append operations, it is recommended to use an offset, and then check the sequence number and all data individually. Initially, a baseline with a latency of approximately 350 ms was tested, without any fixes required. Later, testing continued until the RPC returns results after fixing the issues. P99 represents the median value of P99 metrics across all rounds of testing. The number of samples and maximum values for each round are stored in JSON format. The time taken for each round of testing is measured separately.

### Replicated Chunks

| Foreground | Repair limit on target disk (MiB/s) | One-page latency (ms) | Whole-Chunk throughput (MiB/s) | Whole-Chunk time (s) | Foreground-only P99 (ms) | P99 with concurrent repair (ms) |
|---|---:|---:|---:|---:|---:|---:|
| Read | Unlimited | 2.91 | 70.3 | 1.82 | 1.01 | 3.31 |
| Read | 64 | 3.09 | 28.9 | 4.43 | 0.98 | 1.51 |
| Read | 32 | 3.36 | 15.4 | 8.31 | 1.03 | 1.39 |
| Append | Unlimited | 3.20 | 69.3 | 1.85 | 1.22 | 3.31 |
| Append | 64 | 3.49 | 29.2 | 4.39 | 1.20 | 1.65 |

Quotas are calculated based on the combination of write operations to target data pages and verification read operations. Each set of user data triggers an equivalent amount of target write and read operations. Therefore, a physical budget of 64 MiB/s corresponds to a logical upper limit of approximately 32 MiB/s. Read operations from the source disk, target metadata, TCP, and foreground I/O are calculated separately. Repair operations on the same disk will still increase the foreground end-to-end latency. During deployment, the upper limit can be set based on the foreground P99 budget of this disk.[Regular replica read with data per round](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-repair/read-0.json) · [64 MiB/s](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-repair/read-64.json) · [32 MiB/s](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-repair/read-32.json) · [foreground append, no speed limit](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-repair/append-0.json) · [foreground append, 64 MiB/s](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-repair/append-64.json)

### EC(6,3)

The source process provides six real Sealed shards with numbers 0, 1, 3, 5, 7, and 8. The target reconstructs the missing shard number 2 locally on CPU 1. The data is generated by independent polynomials, and byte-by-byte checks are performed on page ranges and entire shards. Each group undergoes strong killing and verification of the sealing status, footer, and data. The speed of recovery is calculated by dividing the bytes of a single shard recovered by the RPC time taken. The source side needs to read approximately six times the number of bytes of the user data. No superposition of the foreground QD1 load is applied during the EC timing.

| User bytes in target shard | Runs | Target limit (MiB/s) | One-page latency (ms) | Time for one full shard (s) | Reconstruction (MiB/s) |
|---:|---:|---:|---:|---:|---:|
| 8,388,627 | 3 | Unlimited | 6.03 | 0.248 | 32.3 |
| 8,388,627 | 3 | 64 | 5.56 | 0.449 | 17.8 |
| 8,388,627 | 3 | 32 | 4.23 | 0.696 | 11.5 |
| 134,217,747 | 1 | Unlimited | 5.66 | 5.413 | 23.6 |

Both the source and target are located on a single machine. Six source shards share one source process. The bandwidth and latency in a real cross-machine topology need to be measured separately.[128 MiB EC original record](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-repair/ec-full.json)

### Retest on the final revision

Submit `76ca08d390202bf336574f95bd98c9c0e851f805` for retry protection against residual repair objects in the same chunk. When the previous temporary object or old read still occupies the physical instance, the full chunk repair will return `Busy`. Retry after the maintainer has reclaimed the resource. 2026-11-20 19:00:02–19:01:13 (Beijing time). Run two sets of benchmarks in the same environment, with three runs for each set. The complete UT uses the same build product.

| Final revision and scenario | 128 MiB whole-Chunk throughput (MiB/s) | Foreground-only P99 (ms) | P99 with concurrent repair (ms) |
|---|---:|---:|---:|
| foreground Read, no speed limit | 70.3 | 1.14 | 3.32 |
| foreground Append, limit of 64 MiB/s | 28.9 | 1.24 | 1.74 |

Each round will simultaneously review original replica bytes, restart readback, and seal EC replicas.[Final version, no speed limit](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-repair/final-read-0.json) · [Final version speed limit](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-repair/final-append-64.json)

### Reproduction

First, prepare the regular Release build directory and the temporary directory on `/data00`. Select a completely new output directory for each run. Only the private images created during testing will be formatted.

```bash
python3 tests/benchmarks/run.py chunkserver --mode repair --backend spdk-aio \
  --build-dir build-release --data-dir /data00/bench --output /tmp/repair-read64 \
  --trials 3 --repair-mib 128 --ec-shard-mib 8 --repair-window-pages 1024 \
  --repair-foreground read --repair-io-mib-per-second 64
```

foreground writing uses `--repair-foreground append --ec-shard-mib 0`. Full-size EC uses `--trials 1 --ec-shard-mib 128`. [Implementation and call contract](../discussion/chunk-repair.md) · [Process failure test report](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-replica-repair/repair-crash.json)

<a id="replica-soak"></a>

## e03671ae and follow-up builds · Single-node ChunkServer chaos runs and repair performance

Measured on 2026-11-20.

2026-11-20, Beijing time. The actual version used is `feature/chunk-repair@e03671ae2b44ff8ddb8cfebedf6159f448ebec35`. The private SPDK AIO image located at /data00 is utilized. Each startup process checks the O_DIRECT flag of write file descriptors. The underlying storage is provided by the ext4 file system, using device /dev/vdb. The source and target processes are independent ChunkServer processes that communicate via TCP loopback. The replication topology is based on the mock MetaServer. Various builds, including those with Photon/SPDK features, as well as those involving fault injection, have been tested using UT tests numbered 12, 48, and 51 respectively. Three new injection points have been added, and these are only included in the fault-based builds. [Building fingerprints and test reports](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-replica-soak/acceptance.json)

### Single-node results

| Run | Seed | Wall-clock duration | Observation |
|---|---|---:|---|
| Complete Chaotic Matrix, three consecutive rounds | 42610–42612 | 10.3 minutes | 324 items passed. Each round includes checking two types of failed Delete operations in the journal, normal read and write operations, and restart attempts. Additionally, it covers issues such as insufficient device space, memory budget, CPU competition, network CRC errors, wait queues, and IO hang. |
| Repair special project, three consecutive rounds | 42330–42332 | 2.7 minutes | 84 items passed. Each round involves testing 13 boundary combinations, and additionally selecting 12 injections at 10%, 35%, or 80% of the total. Record the actual hit sequence numbers. |
| Single target process long run | 42777 | 23.8 seconds | The same process released 256 different physical instances, received 376 repair calls, and other Chunks on the same disk completed 1,856 appends with actual offsets and byte-by-byte reads. After a forced restart, the final repair data and all foreground ACKs were rechecked. |

The first two groups actually triggered 110/132 single-point fix tests. The RPC return codes, release flags, UID, EOF, read boundaries, and bytes successfully read were verified independently. For the consecutive isolation and replacement scenarios, 54 published metrics and receipts were also checked. Some of the loops were parallel, and the durations were counted separately. [Complete round](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-replica-soak/full-manifest.json) · [Repair round](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-replica-soak/replica-manifest.json)

In the complete matrix, there are 1,536 pairs of non-injected concurrent write and read operations, as well as 36 random downtime points. The recorded byte loss for these points is 0. When the IO for Read and Append operations never returns, another Chunk can still be successfully read or written. After an active shutdown, the client disconnects within 19–26 ms. The shutdown tool forcibly terminates the hung process within 2,056–2,063 ms. After the original disk is restarted, the append operation is successful. This includes process exit and recovery. Memory tests trigger budget rejection and allocation errors. Real cgroup OOM-kill and SSD power failure still require corresponding environmental acceptance tests.[Item-by-item acknowledgment](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-replica-soak/full-42610.json)

During the long-running process, any Busy errors, resource injection issues, and I/O errors are counted as retries. If a failure occurs, no new UID can be released. After the injection stops, the number of successful repairs and verified_bytes match all successful acknowledgments. The chunk_meta_checkpoint is updated to the latest chunk_journal_sn. Only two active physical positioning records remain in the directory, and the number of preparations is zero. The long-running process samples the same target PID every 750 milliseconds. From the 2nd second until the PID exits, the observed RSS range was 103.6–104.2 MiB, with 36–41 open file descriptors.[Long run acknowledgment and sampling](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-replica-soak/resident-42777.json)

### Failures observed and how they were handled

| Scenario | Observed result | Current handling |
|---|---|---|
| Old spdk blob deleted successfully, followed by a single device flush failure | The backend marks the deleted physical ID as unknown ownership. After 12 seconds, two active objects still occupy three location records, affecting the reuse of the same ID. | Fixed. Instance verification is retained, and the positioning record is released after retrying the incomplete flush. The test requires the original process to recreate with the same ID, and after forcefully killing and restarting, the new data should be read. |
| The just-deleted ID is being recreated. The journal for the creation has been written, but a synchronization error occurred. At this time, the ID is being deleted again. | The original implementation returns success and deletes the new object. After restarting and replaying, the new directory entry points to the missing spdk blob, and the status becomes BrokenNotAvailable. | Fixed. During disk-level isolation, Delete returns JournalUnavailable. Wait for the old reader to complete the Delete operation, which will also be reviewed. After recovery, the journal will choose which instance to retain. |
| Intermediate version 4fc81ad, seed 42220, the preparation time for data on the source side exceeds 500 ms. | When running with other builds/tests on the same disk, the service recorded 531,090 µs of pending requests. The client read EOF, and the test exited with 1. The injection plan for this source is not enabled. | Recorded as a failure in this round. Replicated the original disk image and restarted the system. The status is Sealed, with 66,280 bytes being consistent byte by byte. It remained consistent after retries and another forced termination. The same old binary and a 500 ms deadline were used to create disks and seal them three times from the same source. All three attempts were successful, and all data was checked after restarting. The caller should query the status in case of disconnection. |
| One page from another stripe version mixed in among the six healthy sources of EC (6,3). | Release: No injection. The source data length, sealing time, and page CRC are all valid. Installation returned success, with a reported verification of 24,511 B, but independent benchmarks found a discrepancy of 4,064 B. Restarting still allowed these incorrect bytes to be read. The six sources of the same generation are completely consistent. | **The distributed automatic repair release access failed.** recommends that when sealing the data, it is necessary to record the immutable strip versions at the upper level, as well as the authoritative content summaries of each target shard. During Install/Replace operations, existing read processes will be utilized for verification. After matching the results, the journal can be used for publishing the updated data. |

Both local defects were reproduced using the pre-modified program, and the actual error reports were retained. The EC counter-examples were written with different content using normal Append/Seal operations, without relying on damaging the local medium. Currently, the bytes reconstructed from the source are used as a reference for read-back. The same error source affects both defects simultaneously. For the positive cases where one of the seven identical sources experiences a read timeout, it is required that this installation remains invisible. The remaining six sources will be reconstructed, and independent byte-by-byte verification will be performed after installation and restart.[Evidence before and after the repair.](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-replica-soak/acceptance.json) · [Original receipt of the EC counterexample.](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-20-replica-soak/ec-authority.json)

### Release-build performance

After the chaotic loop ends, run the production service without any injection. Each group performs 3 rounds, with each round fixing 128 MiB + 19 B of data. The source/target owners are located on CPUs 0 and 1, respectively. The foreground process performs 4 KiB QD1 operations on another Chunk. The total throughput is calculated based on the logical bytes that have been read back and published. The median values from three rounds are shown in the table, with the arrow pointing from the f074ffd with the same configuration in the same machine to the current result. The target 64 MiB/s limit is also considered when calculating both writing to disk and reading back.[Historical benchmarks.](#lifecycle-v12)

| Foreground and target repair limits | Whole-Chunk repair (MiB/s) | Single-page repair in this run (ms) | Foreground-only P99 in this run (ms) | Foreground P99 during repair (ms) |
|---|---:|---:|---:|---:|
| Read, no speed limit. | 70.3 → 70.3 | 2.82 | 0.98 | 3.27 → 3.30 |
| Append, 64 MiB/s | 28.9 → 28.9 | 2.64 | 1.20 | 1.75 → 1.77 |

Another set of observations on concurrent operations on the same disk was conducted while the complete chaos test still utilized the same /dev/vdb device. The Read group achieved a throughput of 58.5 MiB/s with a P99 latency of 4.49 ms, while the Append group achieved a throughput of 26.5 MiB/s with a P99 latency of 1.84 ms. The background load of this group varied throughout the test phase, and it was used solely to demonstrate the actual range of contention during the test.[Concurrent Read](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-soak/contended-read-0.json) · [Concurrent Append](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-soak/contended-append-64.json)

Performance data includes the start and end times, number of samples per round, process binary fingerprint, and complete commands. This measurement is for short-term single-node load, and tail latency varies with disk queue and host scheduling.[foreground Read](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-soak/read-0.json) · [foreground Append](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-20-replica-soak/append-64.json)

### Retest

```sh
python3 tests/chaos/run.py chunkserver --build-dir build-chaos --backend spdk-aio \
  --data-dir /data00/scratch --output /data00/scratch/chaos-full --seed 42610 --trials 6 --rounds 3
python3 tests/chaos/run.py chunkserver --build-dir build-chaos --backend spdk-aio \
  --data-dir /data00/scratch --output /data00/scratch/chaos-replica --seed 42330 --trials 12 --rounds 3 --replica-faults-only
python3 tests/experiments/ec_repair_authority.py --build-dir build-release \
  --data-dir /data00/scratch --output /data00/scratch/ec-authority.json
```

The output directory path is required for chaos testing, but the scratch directory already exists. The EC experiment will return exit code 1 and retain the image in case re-testing is needed after correcting the release contract.[Test entry and construction instructions](../../tests/README.md)
