# ChunkServer memory and DMA

Allocation, buffer reuse, data copies and SPDK AIO comparisons. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| 96dd8065 to a9b05424 and 9b64a11-based trials | [Shared DMA buffers and SPDK AIO](#shared-dma) | 2026-11-18 |
| Initial allocator and DMA builds, where recorded by artifact | [Single-node memory and IO performance](#single-node-performance) | 2026-11-17 |

<a id="shared-dma"></a>

## 96dd8065 to a9b05424 and 9b64a11-based trials · Shared DMA buffers and SPDK AIO

Measured on 2026-11-18.

The shared DMA has been tested in an A/B configuration on both memory devices and actual storage volumes. The timing window for the AIO group is from **00:52:33–00:56:20** Beijing time. The old version is `96dd806528ced36626627042e2caf1ccb7f7a4be`, while the DMA version is `a9b0542474ff4ecb4dfb76f05d2d710c0e84fa59`. Both versions use the same AIO benchmark entry. Actual tests were conducted using the C++ SDK, Client C ABI, TCP loopback, ChunkFS, SPDK AIO, and `/data00` ext4. The block device seen by the guest is virtio `/dev/vdb`. All 132 runs checked the O_DIRECT flag of the image fd. [Times and commands for each run](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-18-aio/comparison/manifest.json) · [Source code, binary, and Client library fingerprints](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-18-aio/provenance.json)

The following table shows the median throughput for each round of preheating and five rounds of formal measurements, in MiB/s. The arrow indicates the transition from baseline to DMA version. There were 11 scenarios for AIO, with 110 formal runs, and a total of 25 GiB of logical data was read and written.

| Storage medium and scenario | Append | Read | Detailed results |
|---|---:|---:|---|
| SPDK AIO, 4 KiB / 8 channel / 8 Chunk | 40.35 → 39.95 | 44.00 → 46.03 | [Results by I/O size](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-18-aio/README.md) |
| SPDK AIO, 16 MiB / 2 channel / 2 Chunk | 216.90 → 224.78 | 178.74 → 178.50 | [Stage timing, copied bytes and admission limits](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-18-aio/README.md) |
| SPDK malloc, 16 MiB / 2 channel / 2 Chunk | 1,101.3 → 1,889.2 | 1,052.7 → 1,256.7 | [Memory-backend report](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-18-dma/README.md) · [Artifact inventory](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-18-dma/final/manifest.json) |

malloc uses the same old commit and the working tree with DMA modifications. The single-stage capacity is 256 MiB. The memory path efficiency of this approach is significantly higher than that of AIO. In AIO, the amount of Append user-land page replication, which is 64 KiB per 8 channels, decreased from 79.906 MiB to 9.928 MiB. The throughput in the same scenario decreased from 443.48 MiB/s to 435.41 MiB/s. The number of bytes copied alone is not sufficient to determine the throughput of the device link.[Copy counts and throughput](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-18-aio/README.md)

### Other experiments that day

The following groups of modifications using `main@9b64a11bd64728d18d545a1071ff3d5257b6014b` and their respective working directories all have independent Release product fingerprints.

| Scenario | Method and results | Evidence |
|---|---|---|
| Batch size for large requests | Single channel, single chunk, 1 MiB, 1 round of preheating, 3 rounds of comparison. After 64 → 256 pages per batch, the number of submissions per request is reduced from 5 → 2 times. Append performance is 202.23 → 210.49 MiB/s, and Read performance is 179.09 → 178.96 MiB/s. | [SDK and SPDK AIO Layered Data](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-18-single-node-bottlenecks.json) |
| Native Flush vs. Modified Conventional Read/Write | New image on the same disk, 4 SDK threads/channels/Chunks. Conduct 5 pairs of interleaved tests based on size. Read of 4 KiB extended to 16,384 tests per round, followed by 7 pairs of tests. Throughput improved from 27.22 to 26.21 MiB/s, with P99 reduced from 1,222 to 1,240 µs. | [Revision and method](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-18-native-flush/README.md) · [Per-run CSVs for seven paired runs](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-18-native-flush/throughput-4k-long.csv) |
| Concurrent Creation of Thin Allocation spdk blobs | 64 connections create 768 objects in the new AIO image. There are three rounds of modifications before and after, and each ID is checked after restarting. The median number of persistent Create operations is 495.67 → 492.93 per second. | [Revision, scale and results by run](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-18-blob-concurrency/summary.json) |

On the same day, the physical I/O patterns of historical overwrite operations were also preserved, which helps to restore the experimental conditions at that time. [In-place spdk blob writes](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-18-blob-overwrite.json) · [4 KiB aligned writes](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-18-aligned-pwrite.json) · [Byte-granularity overwrites](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-18-byte-pwrite.json)

<a id="single-node-performance"></a>

## Initial allocator and DMA builds, where recorded by artifact · Single-node memory and IO performance

Measured on 2026-11-17.

Archived on 2026-11-17. Tested builds, media and raw measurements are identified in the [build record](chunkserver-io.md#client-and-crc-provenance)

Current performance/integration validation uses **SPDK AIO on the target storage mount**.
The [2026-11-18 /data00 comparison](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-18-aio/README.md)
covers 4 KiB–64 MiB, five interleaved trials per version, verified O_DIRECT and separate crash recovery.
Large reads were nearly unchanged; 16/64 MiB writes improved about 3.6%/3.1% on this AIO path.
Malloc remains useful for fast UT and isolating CPU/memory costs; its speedups do not establish storage-device gains.
See [test commands and default backend policy](../../tests/README.md).

The historical allocator/prototype measurements below predate the Append/Read limit increase from 1 MiB to
4 MiB and then to the 16/64 MiB soft/hard limits with wire CRC. They retain their
recorded payload and aggregation settings; they do not measure the latest RPC CRC implementation. See the current
[API contract](../discussion/single-node-api.md) for limits.

### First allocator version

The 2026-11-17 hardening pass adds a common budget for live C++ allocations,
Photon stacks and external reservations; see [memory budget](../discussion/memory-budget.md).
The historical performance numbers below predate that accounting change and do
not establish its CPU cost or an RSS bound.

Executable targets default to `KYTE_PROCESS_ALLOCATOR=jemalloc`; `system` is an
explicit build-time alternative. Global malloc/new/STL allocations in those
processes use that allocator. `libkytestore_client.so` does not force an embedding
application to replace its process allocator; `readelf` confirms no jemalloc
DT_NEEDED on the client shared library.

`include/kytestore/memory.h` exposes `Allocate/Free`, `New<T>/Delete<T>` and
`MakeUnique<T>`. Constructors, destructors, exceptions, alignment and cross-thread
free are tested. Small objects reuse jemalloc size classes and thread caches.
No extra per-type slab/free-list is introduced. Stack request objects stay on the
stack; already pooled STL objects do not need redundant wrappers.

SPDK DMA memory is a separate, owner-confined bounded pool with provider callbacks
using `spdk_zmalloc/spdk_free`. It is reserved for IO, not ordinary objects. Default
32 * 64 * 4096 = 8 MiB. The pool waits cooperatively and tracks leases/waiters;
shutdown cannot free it while an acquisition is waking up. Pool sizes, batching,
waits and allocations are observable. Per-request allocation remains selectable
only for baseline comparison. This separation follows the ordinary allocation
behavior described by [jemalloc](https://jemalloc.net/jemalloc.3.html) and the DMA
buffer requirements of [SPDK Blobstore](https://spdk.io/doc/blob.html).

### 2026-11-17 initial measurements, before API/concurrency follow-up

Release, GCC 12.2, jemalloc 5.3.0, pinned Photon/SPDK versions listed in
[SPDK setup](../discussion/phase2-spdk.md). Three fresh processes per case, run serially without
concurrent compilation. Malloc bdev only: **these are software/memory-path results,
not NVMe or persistent-device throughput**. One active request stream per layer;
owner is pinned by EAL, and same-process SDK threads inherit its CPU affinity.
This does not measure maximum cross-Chunk concurrency.

Baseline: 1 page/IO, DMA allocation/free per IO. Optimized: 64 pages/IO, bounded
reusable DMA buffers. Table shows median MiB/s across three trials.

| Payload | Layer / operation | Baseline | Optimized |
|---|---|---:|---:|
| 4 KiB | LocalChunkStore append | 617.9 | 955.5 |
| 4 KiB | SDK append | 165.9 | 186.1 |
| 64 KiB | LocalChunkStore append | 1237.9 | 3007.7 |
| 64 KiB | SDK append | 777.3 | 1301.0 |
| 1 MiB | Blobstore write | 2064.6 | 15916.9 |
| 1 MiB | ChunkFS write | 2090.1 | 16731.5 |
| 1 MiB | LocalChunkStore append | 1226.5 | 3453.3 |
| 1 MiB | RPC append | 966.3 | 1941.6 |
| 1 MiB | SDK append | 947.5 | 1856.0 |
| 1 MiB | SDK read | 781.3 | 1319.5 |

64 sequential 1 MiB appends submit 16466 IOs in the baseline versus 320 with
batching; hot-path DMA allocations fall from 16466 to zero after preallocation.
The first standalone 1 MiB append spans 257 physical pages and takes five batch
submissions. Batch 16 is also measured: 1 MiB SDK append 1808.5 MiB/s vs 1856.0 at
64, so the final increment is modest. The default 64 is a first measured choice,
not a universal optimum for every device or workload.

Raw Blobstore/ChunkFS repeatedly overwrite a fixed extent; upper layers append
across precreated Chunks. Raw reads verify contents outside timing, upper reads
verify every returned payload inside timing. Layer gaps are not isolated cycle
attribution. Median p50/p99, CPU, process high-water RSS and IO/pool counters are
in [raw CSV](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-spdk-memory/layers.csv). Each case also
has its full log and per-trial CSV. Different small cases can reverse ordering due
to noise; no fixed regression threshold is inferred from three runs.

The 64-byte small-object benchmark performs 5.12 million New/Delete pairs in
waves of 256 live objects. Median: system 14.1183 ns/pair, jemalloc 12.8333 ns/pair,
about 9.1% less elapsed time in this microbenchmark. It does not establish an RSS
advantage or superiority on all application workloads. Cross-thread ownership
and over-alignment are correctness tests, not throughput benchmarks.

### Reproduce and remaining costs

```sh
cmake -S . -B build-memory-system -DCMAKE_BUILD_TYPE=Release -DKYTE_PROCESS_ALLOCATOR=system
cmake -S . -B build-memory-system -DKYTE_BUILD_EXPERIMENTS=ON
cmake --build build-memory-system --target kytestore_memory_bench kytestore_ut
python3 tests/experiments/archive/run-spdk-bench.py build-v2-spdk build-memory-system /tmp/kyte-bench-results
```

`kyte_spdk_layers_bench BATCH_PAGES DMA_CACHE PAYLOAD_BYTES` runs direct Blobstore,
ChunkFS, LocalChunkStore, RPC and SDK, with exact content verification. It opens
only a malloc device. Payload sizes are 4 KiB, 64 KiB and 1 MiB; the runner compares
(1, uncached), (1, cached), (16, cached), (64, cached) over three rounds.

Remaining costs include page framing/CRC, TCP kernel copies, response buffers,
SDK handoff, metadata hash allocation, and preallocated-tail startup scans.
SPDK AIO still uses Linux file IO; same owner/callback affinity is not proof of a
fully nonblocking kernel submission. The API/concurrency follow-up below measures bounded parallel channels and
aggregation. End-to-end zero-copy and maximum hardware throughput remain unproven.

### API/concurrency follow-up: three parameter sweeps

The final implementation uses one ClientCore OS/Photon owner, an eventfd bridge,
bounded cooperative RPC channels, per-Chunk writer scheduling, borrowed append
iovecs and direct SDK receive buffers. Request and response headers share writev
with their payload. There is no timer delaying writes to fill a batch. The server
retains its single owner through ChunkFS, SPDK submission and completion.

The initial sweep ran 30 processes / 60 samples; the tuning sweep ran 42 / 84.
The final sweep ran **48 fresh processes / 96 samples**, three trials per case,
serially without concurrent builds or other tests. All returned payloads and
automatic offsets are checked. Each payload contains its Chunk ID and request
sequence. This is still **malloc bdev software throughput, not real NVMe**.

Server runs on the first allowed CPU, ClientCore and 32 ordinary caller threads
on the remaining allowed CPUs. The benchmark clears inherited EAL affinity before
creating client threads. The owner-side harness sleeps cooperatively while waiting
for external callers, avoiding an always-runnable coordinator that distorts Photon
event polling. This setup differs from the earlier single-stream layer benchmark;
the absolute numbers should not be compared across those two harnesses.

Legacy means the saved **pre-API-change client shared library**, using its original
C ABI and one serial channel, against the **same current server** as the new SDK.
It is not a clean build of the repository HEAD. Binary SHA256, CPU affinity and
base Git SHA are in [provenance](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-final/provenance.json).
`ldd` was also checked to resolve the legacy benchmark to that saved library.
The server, allocator, payload, caller count and content validation are held fixed.

Median MiB/s over three trials, 32 Chunks, 32 callers; each writes and reads 64 MiB
in total. Default now means **2 channels, max 64 append fragments**.

| Payload / operation | Legacy serial Client | Current default | Change |
|---|---:|---:|---:|
| 64 KiB append | 949.8 | 1438.4 | +51.4% |
| 64 KiB read | 864.3 | 1609.9 | +86.3% |
| 1 MiB append | 1540.0 | 1713.8 | +11.3% |
| 1 MiB read | 1354.3 | 1878.5 | +38.7% |

1 MiB median p99: append 18.22 -> 14.36 ms, read 26.86 -> 16.91 ms.
These latencies include queueing by 32 callers. The 1 MiB case has 64 operations,
so its p99 is near the slowest request; these short trials are not a long-duration
latency SLA. CPU seconds and process high-water RSS are recorded in the CSV;
they are whole-process observations, not isolated allocator or server costs.

The channel scan is deliberately retained, including regressions:

| Channels | 64 KiB append / read MiB/s | 1 MiB append / read MiB/s |
|---:|---:|---:|
| 1 | 825.1 / 983.2 | 1422.0 / 1498.3 |
| 2 | 1438.4 / 1609.9 | 1713.8 / 1878.5 |
| 4 | 1422.9 / 1755.3 | 1698.0 / 2004.3 |
| 8 | 1416.0 / 1725.4 | 1283.4 / 1721.7 |
| 32 | 1092.1 / 1627.9 | 759.5 / 1414.4 |

Two channels balance large writes and concurrency on this host; four can improve
reads. A single new channel is not universally faster than the legacy client.
32 channels increase the 1 MiB write p99 to 59.51 ms and triggered 0/1/3 Busy
responses across the three trials. The load generator retries **only definite
Busy rejections**, waits 100 us, includes that wait in latency/throughput, and
reports `busy_retries`. It never replays OutcomeUnknown or IO errors. Default
cases had zero Busy responses. Production defaults still use ordinary admission;
the benchmark increases both byte budgets to 256 MiB so 32 one-MiB calls fit.
Device latency and memory working set differ on NVMe; retune there instead of
assuming the largest channel count or IO depth is best.

For **one Chunk, 32 concurrent producers, 64 KiB each**, turning aggregation on
raises median append throughput from 878.7 to **1537.6 MiB/s** (+75.0%).
1024 API calls produce 1025 total RPCs without aggregation versus 74 median
(73/74/78 across trials) with aggregation, including one initial GetInfo.
Each caller's assigned offset is verified as disjoint and its exact payload read
back. There is no request-level durable atomicity claim for the aggregated RPC.

### Chunk count and the metadata-capacity fix

The 1024-Chunk fixture originally failed creating Chunk **520** on a 1040 MiB
malloc bdev with 1 MiB Chunks. SPDK's default extent table used a separate metadata
page for each preallocated spdk blob; the default metadata budget is one page per
cluster. Native inline extent descriptors fix this for fixed-size Chunks without
adding another allocator or increasing per-request work. An image containing old
extent-table spdk blobs was reopened and its recovered data verified. The 32-Chunk
CTest regression uses a smaller 48 MiB device to catch the same issue.

Final scale cases create **1024 live Chunks**, then 32 callers append/read distinct
IDs through 2 or 32 channels. All payloads are verified in three runs per setting.
At the default 2 channels, median append/read is **1289.3 / 1575.6 MiB/s**.
Hot IO reports zero DMA allocations and no pool waits in these cases. This is
1024 resident Chunks with bounded simultaneous IO, not 1024 unbounded in-flight
operations. The simulated device dominates the roughly 1.1 GiB process RSS.

Separate directory-only benchmarks populate 100,000 / 1,000,000 ChunkMeta records
and execute five million random lookups, updating every second lookup. Median
42.84 / 68.41 ns per iteration, with 27,520 / 117,492 KiB process high-water RSS.
This validates directory scale, **not a million open files/spdk blobs or concurrent
IOs**. Actual file FD limits, Blobstore capacity, restart scans and the retained
journal remain practical scale limits.

Final [CSV](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-final/clients.csv) includes
per-trial latency, throughput, RPC/IO counts, DMA pool counters and Busy retries.
The [initial sweep](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-concurrency/clients.csv)
and [tuning sweep](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-tuned/clients.csv) are
retained, along with [metadata exhaustion](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-scale-failure/create-limit.log)
and the [aborted admission run](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-admission-failure/chunks-current-1048576-32-64-1.log).
Failed/incomplete attempts are not counted as successful final trials.

```sh
python3 tests/experiments/archive/run-client-bench.py build-v2-spdk /path/to/saved-legacy-client /tmp/client-results
# Current code only, no saved baseline needed:
build-v2-spdk/kyte_spdk_client_bench_current chunks 2 64 32 1048576
build-v2-spdk/kyte_spdk_client_bench_current auto   2 64 32 65536
build-v2-spdk/kyte_spdk_client_bench_current scale 2 64 32 65536
```

### Copy inventory and remaining work (updated 2026-11-18)

| Boundary | Current behavior |
|---|---|
| SDK -> C ABI -> ClientCore | Borrow input until completion; no concatenated append payload; bounded offset/capacity hints |
| Client -> TCP / response -> Client | Vectored send of header + fragments; direct receive into SDK's private destination or opt-in caller buffer |
| TCP -> Server | Vectored receive directly into page payload slots; kernel socket copies remain |
| Server -> data pages | RPC and ChunkFS share bounded DMA loans; only old tail prefix/snapshot copies remain |
| ChunkFS -> SPDK | Batch path has no extra DMA staging copy/allocation; scalar tail snapshot path can still copy a page |
| SPDK -> Server response | Read verifies all owned pages, then sends payload views; no response string |
| C compatibility Read | Keeps an extra copy to preserve the original unchanged-buffer-on-error contract |

The [shared DMA design](../discussion/dma-zero-copy.md) retains whole-frame CRC/error semantics,
uses all-or-nothing request loans and separates network-held memory from IO depth.
Its [five-round comparison](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-18-dma/README.md)
records throughput, copy counters, resident-memory cost and small-write variability.
Tail snapshots, copying LocalChunkStore convenience overloads, TCP kernel copies and
malloc-bdev device emulation remain; full end-to-end hardware zero-copy is unproven.
Real NVMe, sustained mixed workloads and power-loss testing remain unverified.

### Layered metrics and write regression attribution

The latest [IO-layer report](observability.md#io-layer-performance) includes five-round timing-mode comparisons,
SHA-matched historical replay, and isolated network payload CRC / scheduling-quantum experiments.
It distinguishes confirmed current costs from the unreproduced historical -16.2% magnitude.
