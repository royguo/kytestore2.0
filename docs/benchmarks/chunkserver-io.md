# ChunkServer foreground I/O

End-to-end disk performance, request semantics, concurrency and historical build provenance. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| 8829540 | [Chunk fio against the guest block devices](#fio-native-block) | 2026-12-03 |
| 424c7c6 and ae50061 | [Native fio, the Chunk Client and SPDK AIO completion](#fio-spdk-aio) | 2026-12-03 |
| a2a8782 and 34911ba | [64 KiB AIO regression check](#reviewed-spdk-aio) | 2026-11-23 |
| bd095cf working tree, wire v12 | [Append with a cached local instance UID](#append-instance) | 2026-11-22 |
| bd095cf working trees | [Latency breakdown for single-flight 4 KiB Append](#append-latency) | 2026-11-22 |
| bd095cf working trees | [Foreground IO, completion polling and scrub on SPDK AIO](#foreground-io) | 2026-11-22 |
| bd095cf working tree | [Sustained throughput of 64 KiB Append and Read](#spdk-aio-64k) | 2026-11-22 |
| c32eb6d baseline and candidate | [Foreground I/O with mandatory Append offsets and authoritative sealing](#expected-offset) | 2026-11-21 |
| 9b64a11 working trees and recorded binary hashes | [Checkpoint, allocation and restart costs](#chunk-costs) | 2026-11-19 |
| aff76b80 and related builds identified per row | [Single-node build and workload provenance](#client-and-crc-provenance) | 2026-11-17 |
| Historical LocalKV and binary-identified builds | [LocalKV and file I/O provenance](#localkv-and-file-provenance) | 2026-11-16 |
| Binaries 0895e3c52908 and c943c4a1a9b2 | [Concurrent reads and a single writer on one Chunk: isolated A/B tests](#concurrent-read-performance) | 2026-11-16 |

<a id="fio-native-block"></a>

## Chunk fio against the guest block devices

On December 3, 2026, we compared the Chunk Client over loopback TCP with native fio on the two virtio disks visible to a 32-vCPU Linux 5.15.120 VM. `/dev/vdb` held the 1 TiB data volume. `/dev/vda1` on the 256 GiB system disk supplied a second guest block target. The guest does not expose the physical drives or host cache policy. The CS and C Client binaries match commit `336a2ec`, merged into `main` at `8829540`. Both fio binaries report 3.33. The release ships a Blob fio engine. These measurements used a separately built synchronous `chunk_fio` operator plugin linked to the matching C Client. [Binary fingerprints](samples/fio-block-device/binaries.csv)

Each primary read cell used three eight-second runs with a rotating engine order, 32 MiB of initialized data per job, a fixed random seed and one outstanding request per job. Each job addressed a distinct Chunk or file extent. Native fio used Linux AIO and direct I/O. The raw reader opened the mounted block device with `--readonly` and `allow_file_create=0`. Each job stayed within a written FIEMAP extent of a dedicated file. The harness compared the first and last blocks through file and block descriptors. The direct-file reader used the corresponding logical extent of the same file. The CS used a separate SPDK AIO image on the same disk, page and RPC CRCs, the default 64-page DMA batch, polling and unlimited foreground bandwidth. Each CS received two logical CPUs. All read fixtures passed fio CRC32C verification before timing. [Individual runs](samples/fio-block-device/runs.csv)

At one outstanding request, Chunk fio retained 98.7% of raw 512 KiB random-read throughput and 40.5% at 4 KiB. At 16 single-flight readers the respective 4 KiB rates reached 40.2 and 40.3 MiB/s. A single asynchronous native job reached 43.5 MiB/s, leaving about an 8% gap to that higher baseline.

### Random reads on the data disk

Bandwidth is the median in application MiB/s. Each percentage divides median Chunk bandwidth by median baseline bandwidth. P99 is the median of each run’s fio total-latency percentile across its jobs.

| IO | Jobs | Raw block MiB/s | Direct file MiB/s | Chunk MiB/s | Chunk / raw | Raw P99 ms | Chunk P99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 11.6 | 12.1 | 4.7 | 40.5% | 0.635 | 1.384 |
| 4 KiB | 4 | 35.3 | 32.1 | 16.6 | 47.0% | 0.799 | 1.630 |
| 4 KiB | 16 | 40.3 | 40.2 | 40.2 | 99.6% | 3.064 | 2.900 |
| 64 KiB | 1 | 103.6 | 107.0 | 59.7 | 57.6% | 0.938 | 1.794 |
| 64 KiB | 4 | 184.3 | 183.3 | 172.8 | 93.7% | 2.638 | 2.441 |
| 64 KiB | 16 | 184.3 | 183.8 | 173.5 | 94.1% | 10.682 | 11.207 |
| 512 KiB | 1 | 184.4 | 183.5 | 182.0 | 98.7% | 3.195 | 3.686 |
| 512 KiB | 4 | 183.9 | 182.2 | 182.3 | 99.1% | 17.433 | 15.794 |
| 512 KiB | 16 | 183.5 | 183.0 | 183.7 | 100.1% | 85.459 | 56.361 |

A separate asynchronous native control used one job on a single 32 MiB range. Its depths below are kernel AIO depths. `chunk_fio` issues one synchronous RPC per job, so the primary comparison uses the same number of single-flight jobs on both sides.

| IO | Native QD16 MiB/s | Native QD32 MiB/s |
|---|---:|---:|
| 4 KiB | 43.4 | 43.5 |
| 64 KiB | 184.8 | 184.3 |
| 512 KiB | 183.8 | 183.7 |

### Sequential writes on the data disk

Both disks held live filesystems. The write control used new private, preallocated ext4 files on `/dev/vdb` with direct I/O. Chunk fio appended sequentially to fresh thin-provisioned Chunks. The measured acknowledgement was ordinary I/O completion without a per-request flush. Each writer issued 16 MiB at 4 KiB or 64 MiB at the larger sizes. One 512 KiB writer contributed 128 latency samples per short run. A raw-write ceiling requires a disposable unmounted volume.

| IO | Writers | Direct file MiB/s | Chunk MiB/s | Chunk / file | File P99 ms | Chunk P99 ms |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 9.5 | 5.5 | 58.5% | 0.717 | 1.303 |
| 4 KiB | 4 | 30.4 | 18.0 | 59.3% | 0.864 | 1.597 |
| 64 KiB | 1 | 112.5 | 60.2 | 53.5% | 0.856 | 2.007 |
| 64 KiB | 4 | 234.6 | 187.3 | 79.8% | 2.408 | 2.736 |
| 512 KiB | 1 | 467.2 | 187.1 | 40.1% | 1.581 | 3.916 |
| 512 KiB | 4 | 234.0 | 223.6 | 95.5% | 17.433 | 17.170 |

The longer 512 KiB control wrote 1 GiB per run. It used larger Chunk capacities to keep a single stream running. Short-file throughput can include bursts that a longer write cannot sustain.

| Writers | MiB per writer | Direct file MiB/s | Chunk MiB/s | Chunk / file | File P99 ms | Chunk P99 ms |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 1024 | 186.5 | 183.0 | 98.1% | 3.195 | 4.014 |
| 4 | 256 | 186.9 | 183.8 | 98.3% | 17.433 | 17.170 |

### Concurrent system and data disks

Two fio processes ran simultaneously. Each disk had its own CS, loopback endpoint and CPU pair. Clients used separate CPU sets. Each result is the median of per-round total bytes divided by the elapsed time spanning both fio job windows. The QD4 read used four distinct ranges per disk. The QD16 read used one shared range per disk, sixteen single-flight Chunk readers or one native asynchronous job. The write used four independent writers per disk with the same finite write sizes as the single-disk test.

| IO | Raw / Chunk read at QD4 per disk, MiB/s | Raw / Chunk read at QD16 per disk, MiB/s | File write / Chunk Append at QD4 per disk, MiB/s |
|---|---:|---:|---:|
| 4 KiB | 51.8 / 33.5 | 64.5 / 59.5 | 51.7 / 38.8 |
| 64 KiB | 353.0 / 329.9 | 353.5 / 332.0 | 418.6 / 369.1 |
| 512 KiB | 348.9 / 348.3 | 351.2 / 351.0 | 396.3 / 395.7 |

### Cost of a single-flight request

Each 4096-byte data page carries a 14-byte header and 4082 payload bytes. A 4 KiB logical request usually touches two physical pages. In the separate QD1 control the CS process accounted for 2.65 disk bytes per application byte, including background work. During the interleaved native fio runs, the same CS with no foreground clients read 2.95 MiB/s. Subtracting that round’s idle rate over the Chunk job window gives an estimated 2.00 physical bytes per logical byte. Native 4 KiB and 8 KiB random reads delivered 3,096 and 2,622 IOPS respectively. Chunk 4 KiB reads delivered 1,212 IOPS. Comparing operations per second keeps the two native request sizes on the same scale. [Chunk page format](../../include/kytestore/protocol/chunk_pages.h)

A separate probe forced one server trace per request on a single connection. It checked random reads against the original bytes and timed consecutive appends. Each direction contained 1,000 requests at 4 KiB, 400 at 64 KiB and 160 at 512 KiB. The client clock brackets the synchronous C API call. The CS clock ends at its response trace. Backend time spans SPDK submission through callback on the owner. The residuals below are calculated per request before taking medians. The interval outside the server trace includes transport, Client scheduling, tracing and the return to the caller. [Trace summaries](samples/fio-block-device/trace-summary.csv)

| Operation | C API P50 µs | CS P50 µs | Backend P50 µs | Other CS time P50 µs | Outside CS interval P50 µs | Median backend submissions |
|---|---:|---:|---:|---:|---:|---:|
| 4 KiB Read | 609.5 | 270.0 | 265.0 | 5.0 | 348.1 | 1 |
| 4 KiB Append | 875.7 | 395.5 | 386.5 | 7.0 | 516.1 | 1 |
| 64 KiB Read | 674.4 | 391.0 | 379.0 | 13.0 | 266.7 | 1 |
| 64 KiB Append | 794.7 | 500.0 | 478.0 | 19.0 | 269.5 | 1 |
| 512 KiB Read | 2080.9 | 1356.5 | 1278.0 | 72.0 | 747.9 | 3 |
| 512 KiB Append | 2422.5 | 1918.0 | 1801.5 | 107.0 | 523.0 | 3 |

All 1,000 traced 4 KiB reads and 1,000 appends used one backend submission per request. Median callback-to-coroutine resumption was 1 µs in both directions. The largest interval to instrument next is the client submission, socket exchange and completion handoff outside the CS trace. Forced per-request logging adds overhead to this probe. The untraced fio measurements above determine throughput and P99.

The CSV includes application byte and operation counts, fio run durations and latency percentiles. `job_iodepth` and `jobs` give the two concurrency controls. Guest-wide sector counters include competing processes. `owner_read_bytes` and `owner_write_bytes` are Linux process I/O counters from the diagnostic fixture. `fio_end_ms` aligns simultaneous jobs.

Set `KYTE_CS_ENDPOINT` to the test CS for the Chunk engine. Use one fio job section per file, extent or Chunk ID with identical block sizes, concurrency, random seed and runtime. A single native read on an initialized, verified extent can be reproduced with the following parameters.

```sh
fio --readonly --allow_file_create=0 --ioengine=libaio --direct=1 --invalidate=0 --thread=1 \
  --name=raw-read --filename="$TEST_BLOCK_DEVICE" --offset="$VERIFIED_PHYSICAL_OFFSET" \
  --size=32m --bs=4k --rw=randread --iodepth=1 --randrepeat=1 --randseed=27341 \
  --norandommap=1 --time_based=1 --runtime=8 --lat_percentiles=1 --output-format=json
```

<a id="fio-spdk-aio"></a>

## Native fio and the Chunk data path

On December 3, 2026, fio 3.33 ran on an ext4 volume backed by a virtio block device. The VM exposed 32 logical CPUs on an Intel Xeon Platinum 8582C. Native fio used Linux AIO and direct I/O on a fully written, private 512 MiB file. Each matrix cell ran twice for six seconds after a one-second ramp. Chunk fio used the internal C Client over loopback TCP and a real ChunkServer with a private SPDK AIO image on the same volume. Each synchronous Chunk job owned its own Chunk. P99 includes fio submission and completion. [Native fio samples](samples/fio-paths/native.csv)

| Operation | Native QD1 MiB/s | Native QD16 MiB/s | Native QD1 P99 |
|---|---:|---:|---:|
| 4 KiB random read | 11.0 | 39.1 | 0.635 ms |
| 64 KiB random read | 92.6 | 179.6 | 1.008 ms |
| 512 KiB random read | 179.7 | 178.7 | 3.080 ms |
| 4 KiB sequential write | 9.4 | 39.1 | 0.733 ms |
| 512 KiB sequential write | 179.7 | 179.3 | 3.113 ms |

With one 512 KiB random reader, Chunk throughput was 178.0 MiB/s on the baseline and 177.4 MiB/s with the accelerated CRC. A 4 KiB logical read typically spans two 4 KiB physical pages because each page carries 14 bytes of framing. The device, physical byte count and concurrency all matter when estimating software overhead. [Checksum measurements](checksums.md#fio-page-crc)

To reproduce a single-disk control, set `KYTE_CS_ENDPOINT` to a test CS and `KYTE_BENCH_CHUNK` to an unused numeric Chunk ID. Repeat the job with one ID per writer for a multi-job run. Native fio used an ordinary private file on the same data volume with `--ioengine=libaio --direct=1`.

```sh
chunk_fio --thread=1 --name=fill --filename="$KYTE_BENCH_CHUNK" --rw=write --bs=64k --size=48m \
  --verify=crc32c --do_verify=0 --verify_state_save=0
chunk_fio --thread=1 --name=check --filename="$KYTE_BENCH_CHUNK" --rw=read --bs=64k --size=48m \
  --verify=crc32c --verify_fatal=1 --verify_state_load=0
chunk_fio --thread=1 --name=measure --filename="$KYTE_BENCH_CHUNK" --rw=randread --bs=64k --size=48m \
  --iodepth=1 --randrepeat=1 --norandommap=1 --time_based=1 --ramp_time=1 --runtime=12 --lat_percentiles=1
```

### Polling and completion events

The same `ae50061` binary ran in poll, interrupt, interrupt, poll order on the same images. Both modes completed I/O on the Photon/SPDK owner. An independent four-second user-mode CPU profile of four 64 KiB Chunk readers on the baseline attributed 26.5% of the server samples to Photon yield, 18.2% to SPDK ticks, 18.1% to the Photon idler, 2.3% to CRC32C and 1.3% to libc memmove. The measurements below include the full CS process. CPU values divide its CPU time over the fio invocation by measured application MiB, including setup and ramp time in the numerator. [Chunk fio samples](samples/fio-paths/chunk.csv)

| Load | Poll → interrupt MiB/s | Poll → interrupt P99 | Poll → interrupt CS CPU ms/MiB |
|---|---:|---:|---:|
| 4 KiB random read, one job | 4.74 → 4.34 | 1.43 → 1.55 ms | 120.27 → 12.60 |
| 4 KiB random read, four jobs | 16.41 → 16.71 | 1.66 → 1.62 ms | 62.34 → 6.26 |
| 64 KiB random read, four jobs | 167.98 → 168.70 | 2.44 → 2.69 ms | 6.33 → 0.73 |
| 512 KiB random read, one job | 175.84 → 177.20 | 3.77 → 3.85 ms | 4.94 → 0.55 |
| 4 KiB sequential Append, one job | 5.64 → 4.67 | 1.34 → 1.52 ms | 97.81 → 12.81 |
| 512 KiB sequential Append, one job | 187.57 → 167.02 | 4.00 → 10.29 ms | 4.69 → 0.63 |

For CPU-constrained deployments using Linux AIO, `--spdk-aio-interrupts` merits a workload-specific trial. Polling delivered better foreground write latency on this VM. The comparative runs used the same affinity, checksums and memory budgets. Both data paths verified the seeded bytes before timing reads. For the end-to-end Blob measurements see the [SDK fio study](blob-reads.md#fio-ready-reads).

### DMA block size

One Chunk reader compared `--batch-pages=64` and `256` in A/B/B/A order. A 4 KiB physical page makes these 256 KiB and 1 MiB DMA blocks. Both configurations had device queue depth 32, a 96 MiB request DMA budget, a 384 MiB SPDK arena and a 1,536 MiB process budget. At depth 32, the two cached pools warm 16 MiB with 64 pages or 64 MiB with 256 pages. An initial attempt with a 128 MiB SPDK arena returned `out_of_memory` when warming the larger pools. The timed comparison used two configurations that both successfully opened the same disk and read the same verified contents. [Pool initialization](../../src/chunkserver/spdk_chunk.cc) · [Chunk samples, campaign `dmablocks`](samples/fio-paths/chunk.csv)

| Random read, one outstanding | 64 → 256 pages, MiB/s | 64 → 256 pages, P99 |
|---|---:|---:|
| 4 KiB | 5.26 → 4.63 | 1.34 → 1.40 ms |
| 64 KiB | 57.74 → 59.37 | 1.81 → 1.78 ms |
| 512 KiB | 158.52 → 174.86 | 13.20 → 3.41 ms |
| 1 MiB | 171.77 → 175.56 | 11.09 → 6.59 ms |
| 4 MiB | 176.26 → 176.37 | 23.59 → 23.59 ms |

One 12-second sample on the smaller blocks pulled the 512 KiB median down. A second comparison reversed the binary order and ran 22 seconds per job, twice per setting. The 512 KiB read measured 176.62 → 174.81 MiB/s, with P99 of 3.72 → 3.49 ms. The 4 KiB control measured 4.80 → 4.94 MiB/s. The larger block delivered no repeatable large-read throughput advantage to justify its additional warm DMA memory on this device. The default stays at 64 pages. [Confirmation samples, campaign `dmacheck`](samples/fio-paths/chunk.csv)

<a id="reviewed-spdk-aio"></a>

## a2a8782 and 34911ba · 64 KiB AIO regression check

Measured on 2026-11-23.

The 64 KiB comparison ran on November 23, 2026, from 00:25:59 to 00:27:14 Beijing time. The baseline was `a2a8782`, whose source tree matches merge `7560f4a`. The reviewed server was `34911ba` on main. The following commit `7acd6d1` updated the chaos fixture. Both servers used Clang 16.0.6, libc++, Release flags and the default SPDK AIO engine. [Versions and binary hashes](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-23-main-aio/run.json)

| Operation | Baseline MiB/s | Reviewed MiB/s | Baseline p50 / p99 (µs) | Reviewed p50 / p99 (µs) |
|---|---:|---:|---:|---:|
| Append | 170.25 | 170.67 | 1,391 / 2,701 | 1,372 / 2,738 |
| Read | 166.66 | 167.81 | 1,408 / 2,711 | 1,418 / 2,719 |

Each number is the median of four runs per build after one warm-up. Build order alternated. Across the measured runs, Append throughput ranges overlapped at 170.43–170.70 MiB/s and Read ranges overlapped at 166.10–168.54 MiB/s. The small movements in throughput and p99 give no evidence of a material change for this workload. Every measured phase completed 8,192 RPCs and 8,192 spdk blob data submissions, with zero IO errors, Busy retries and recorded staging-copy bytes. Every Read matched its submitted payload. [Per-run timings and counters](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-23-main-aio/trials.csv)

The benchmark exercised a loopback SDK and RPC server in one process. Four callers used four independent Chunks, four channels, a batch size of one and IO depth four, pinned to CPUs 8–15. Each measured phase transferred 512 MiB of user data through a fresh direct-IO image on `/data00` (ext4, virtio `/dev/vdb`). The benchmark uses its own lifecycle fixture and samples one request in 64. Separate-process throughput and the sustained concurrency sweep have separate measurements. [Raw commands, logs and stage counters](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-23-main-aio/observations.tar.xz) · [Separate-process and concurrency measurements](#spdk-aio-64k)

<a id="append-instance"></a>

## bd095cf working tree, wire v12 · Append with a cached local instance UID

Measured on 2026-11-22.

On 2026-11-22 at 14:23 CST, the Release Chunk SDK and ChunkServer ran over Photon TCP loopback with an SPDK AIO image on `/data00` (ext4, `/dev/vdb`, Linux 5.15.120.bsk.3-amd64). The working tree was based on `bd095cf` and used wire v12 and Client ABI 5. The benchmark executable SHA-256 was `7f0bb258a98ae46ae2fe29a1b99dd7afa2dfaced385987fcce3ba1a982b8e9a6`. The Client library SHA-256 was `d83d151f2525dc0c1d626e46f8cda08ed2ddf6c96d1fec932e42a015fdd6f0d2`.

Four application threads used four connections and four independent chunks. Each thread issued 128 Appends followed by 128 Reads. The fixture cached each UID before timing and checked the read data and append offsets. Each payload size had one warmup and three measured trials, with process affinity 8–13 and metrics sampling every 64 requests. The benchmark uses a volatile lifecycle fixture. [Benchmark](../../tests/benchmarks/chunkserver_bench.cc) · [Runner](../../tests/benchmarks/run.py)

| Payload | Operation | Median throughput (MiB/s) | P99 latency across the three trials (ms) | Business RPCs / SPDK data submissions per trial |
|---|---|---:|---:|---:|
| 4 KiB | Append | 21.17 | 1.219–1.498 | 512 / 512 |
| 4 KiB | Read | 27.37 | 0.919–1.246 | 512 / 512 |
| 64 KiB | Append | 189.33 | 2.477–2.953 | 512 / 512 |
| 64 KiB | Read | 170.21 | 2.484–2.598 | 512 / 512 |

Each of the 6,144 measured calls issued one business RPC and one SPDK data submission. The counters recorded zero admission retries. The submission count measures the Blobstore data path. A device can split a submission internally. [Individual trials](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-rpc-tracing/uid-v12.csv)

<a id="append-latency"></a>

## bd095cf working trees · Latency breakdown for single-flight 4 KiB Append

Measured on 2026-11-22.

On 2026-11-22 from 17:37 to 17:44 Beijing time, a C++ SDK process wrote to a separate ChunkServer over loopback TCP. For ordinary requests, GCC 12 with libstdc++ measured **475.2 µs** at P50 and **967.6 µs** at P99. Clang 16 with libc++ 16 measured **468.2 µs** and **934.8 µs**, respectively. On both builds, the longest stage ran from spdk blob write submission to its callback. Waking the synchronous SDK caller also contributed to tail latency. [Build fingerprints and results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/summary.json)

### Workload and revisions

- The workspace was based on `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` and included uncommitted lifecycle, RPC, data-path and dual-standard-library changes. The production Release build used jemalloc and hardware CRC32C. Fault injection and coverage were disabled. It used Client ABI 7 and wire v15.
- Hardware and OS were an Intel Xeon Platinum 8582C KVM guest running Linux 5.15.120.bsk.3-amd64. The server owner used CPU 8 and clients used CPUs 9–11. SPDK v25.09 AIO used an ext4 file on `/data00`. The guest saw virtio `/dev/vdb`. The server image descriptor was checked for `O_DIRECT`. The owner polled for write completion. An ordinary Append returned without an additional per-request flush.
- One synchronous producer used one connection to a preallocated Writable Chunk. Batch size and request depth were both 1. Each run issued 3,072 sequential Appends of 4,096 B each. SDK timing excluded Create, GetInfo, input generation and data validation. The server ran its production journal and maintainer with a 60-second checkpoint interval and a 30-second metrics interval. No Chunk awaited repair.
- Each toolchain ran six ordinary and six diagnostic rounds. Ordinary runs sampled latency at the default 1/64 and disabled request tracing. Diagnostic runs sampled metrics for every call and forced a trace every 17 calls. All 73,728 Appends checked the returned offset and EOF. All 24 server instances passed a full readback after restart. Percentiles were computed over the pooled per-call samples from the independent processes. [Per-call SDK data](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/standalone-calls.csv.gz) · [Results by run](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/trials.csv)

### SDK round trip and server-side timing

| Normal runs, 18,432 operations per toolchain | Mean (µs) | P50 µs | P95 µs | P99 µs |
|---|---:|---:|---:|---:|
| GCC 12 + libstdc++ | 496.3 | 475.2 | 755.0 | 967.6 |
| Clang 16 + libc++ | 480.2 | 468.2 | 728.0 | 934.8 |

The following table shows 1,080 forced traces built with GNU. The start and end times of SDK calls and the `start_mono_us` of CS use the same monotonic clock on the same host. The four segments can be added together for a single request. The proportion is calculated by dividing the total time of each segment by the total end-to-end time. The percentiles are calculated independently for each segment.[Matched SDKs and CS Traces](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/standalone-traces.csv.gz)

| Non-overlapping intervals in the same request | Mean (µs) | Share | P50 µs | P95 µs | P99 µs |
|---|---:|---:|---:|---:|---:|
| SDK Enters Append → CS Receives First Batch of Request Headers | 39.4 | 7.7% | 21.5 | 65.1 | 365.6 |
| During the period from receiving the request header to preparing to respond, backend IO is deducted. | 7.9 | 1.5% | 8 | 10 | 21 |
| spdk blob Submission → Write → Owner Receives Completion Callback | 330.7 | 64.3% | 254 | 502 | 830 |
| CS Prepares to Print Trace and Send Response → SDK Returns | 136.2 | 26.5% | 167.3 | 246.5 | 326.4 |
| **Complete Append** | **514.2** | **100%** | **477.4** | **785.3** | **1,072.6** |

CS takes an average of 338.5 µs to receive a header and prepare to respond. The backend interval includes spdk blob, Linux AIO, file system, virtual block devices, and the time when the owner observes the completion of the callback. The last section includes synchronization logs, response sending, loopback delivery, Client receiving a receipt, and waking up the SDK caller. The regular group measured the user latency without forced logs.

**One request from the run.** In round 4, `trace_id=7001003` was at the diagnostic group’s end-to-end P50. Its four segments were **21.436 + 9 + 244 + 202.949 = 477.385 µs**. Client enqueue to selection took 12 µs, request CRC took 1 µs and send took 5 µs. Page assembly on CS took 1 µs. The submission-slot wait was 0 at microsecond resolution. The caller resumed **178 µs** after the Client completed the request. [Raw records from both ends](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/example.log)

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

The intervals of response headers from the client cover the server's IO operations. The CS packet reception process also calculates CRC. Operations less than one microsecond are recorded as 0 with microsecond precision. Among the 11 slowest transactions, 9 were caused by backend IO operations, while the other two mainly occurred outside the interval for server preparation to respond.[Phase-based distribution and P99 samples](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/summary.json)

### Why some SDK calls take about 200 µs

Additional three pairs of tests were conducted on the GNU build. All server-side request traces were disabled, and metrics for the client-side reading phase were measured. Among the 9,216 cases without kernel analysis, the P50 time from client marking to thread recovery was **12 µs**, the P95 time was **209 µs**, and the P99 time was **281 µs**. This issue also exists with the synchronized SDK path itself. [Call thread measurement results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/scheduler.json)

Another 9,216 transactions were executed under Linux `perf` environment. Only the events `sched_waking`, `sched_wakeup`, and `sched_switch` related to SDK thread operations were collected. 9,204 transactions could be uniquely identified within the same batch of data. Among them, 2,735 transactions involved a client recovery time of at least 100 µs, with an average of **180.2 µs**. The average time for the kernel to wake up a thread until it becomes ready to execute is **170.2 µs**, while the time from when a thread becomes ready to be assigned to the CPU is **2.6 µs**. In 2,734 cases, the previous thread running before the new thread started was an idle guest thread. The focus was on verifying the costs associated with synchronization between threads and waking up idle vCPUs. It was also necessary to distinguish between host-level scheduling and physical CPU hibernation, which requires host-level monitoring. [Schedule samples one by one](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/scheduler-calls.csv.gz)

### Device comparison by physical write size

Each 4,096 B data page holds a 14 B header and 4,082 B of user payload. At the sequential offsets in this test, the 3,072 logical Appends per run included **3,063 writes of 8 KiB and 9 of 12 KiB**, totaling 25,202,688 B. The embedded benchmark counters confirmed the byte totals on both builds. Each run issued 3,072 RPCs and 3,072 spdk blob data submissions, with 0 tail-page reads or DMA waits. Lower layers can split a single blob submission at storage boundaries. [Storage counters with logging disabled](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/summary.json)

fio 3.33 performed six pairs of writes on the same mount point's pre-write files, using the same overlap offset, length, and QD1 replay method. The tests were conducted in alternating cycles of blocking waits and user-level polling. The fio results are based on the median value of each round. [fio pairing results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/fio-completions.json)

| Completion mechanism | P50 µs | P99 µs |
|---|---:|---:|
| fio Linux AIO, blocking for completion | 462.8 | 741.4 |
| fio Linux AIO, user state polling for completion | 258.0 | 553.0 |
| CS default polling, spdk blob submission to callback | 254 | 830 |

The CS backend median value is close to the polling fio results, but there is still a gap in P99. Both use separate files and different software stacks, so this difference cannot be directly attributed to SPDK. The latency of the current workload in terms of admission, writer latency, DMA, and group pages is within microseconds. Continuing to reduce CRC or page replication will result in less improvement in latency for single-channel 4 KiB operations compared to improving the wake-up of synchronous call threads.

### Reproduction

Independent process driver, C++17 SDK measurement program, embedded benchmark list, and analysis program are all included in the reproduction package. The scheduling and fio packages also include the kernel event filtering method, pairing order, and original fio JSON.[Main test reproduction package](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/reproduction.tar.gz) · [Scheduling and fio reproduction package](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-append-latency/diagnostic-reproduction.tar.gz)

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

<a id="foreground-io"></a>

## bd095cf working trees · Foreground IO, completion polling and scrub on SPDK AIO

Measured on 2026-11-22.

On November 22, 2026 we compared the baseline, the optimized default and the optimized event-driven configuration. The builds came from local `main` at `bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63`. The baseline already scheduled maintenance independently and checked the sealed source revision before pinning it. Both optimized configurations remove redundant Client dispatcher wakeups, borrow socket vector descriptors, lend immutable cached tail pages to Reads and reduce the default healthy scan from 32 pages to eight per 10 ms tick. The default polls outstanding IO on the disk owner. `--spdk-aio-interrupts` waits for completion events on that same owner. The Release builds use GCC 12.2, libstdc++, jemalloc and hardware CRC32C with fault injection disabled. The host had 32 logical CPUs on an Intel Xeon Platinum 8582C. All data IO used separate direct-IO images on `/data00`, backed by ext4 on virtio `/dev/vdb`. [Binary fingerprints, environment and results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/summary.json)

### Foreground comparison

Each cell lists **baseline / optimized default polling / optimized completion events**. Six blocks covered all six orderings of the three configurations. The benchmark used one connection per synchronous producer, 3,000 operations per producer at 4 KiB QD1, 640 at 64 KiB QD1, 800 at 4 KiB with four producers, and 1,024 at 512 B QD1, for each of Append and Read. Rows are medians of the six trial results. P99 is the median of the within-trial P99s. CPU is process user plus system time divided by completed calls. Unit tests, fault injection and sampling profilers were stopped for the whole series. [Individual trial CSV](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/trials.csv) · [Aggregate stage times and copy counters](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/stages.csv)

| Payload | Producers | Operation | Throughput MiB/s | P50 µs | P99 µs | CPU µs per call |
|---|---:|---|---:|---:|---:|---:|
| 4 KiB | 1 | Append | 9.3 / 8.9 / 8.9 | 378.3 / 333.5 / 310.7 | 892.3 / 905.9 / 1,068.0 | 387.0 / 377.5 / 68.4 |
| 4 KiB | 1 | Read | 13.3 / 13.3 / 16.2 | 210.1 / 177.9 / 190.4 | 728.2 / 770.5 / 768.9 | 261.0 / 229.1 / 53.4 |
| 64 KiB | 1 | Append | 107.8 / 101.2 / 78.6 | 519.2 / 565.7 / 816.3 | 1,186.2 / 1,250.5 / 1,525.3 | 544.0 / 540.4 / 141.9 |
| 64 KiB | 1 | Read | 89.1 / 111.4 / 83.3 | 760.2 / 573.2 / 813.9 | 1,399.5 / 1,091.5 / 1,586.3 | 514.0 / 433.6 / 159.4 |
| 4 KiB | 4 | Append | 22.9 / 23.1 / 31.3 | 629.1 / 585.1 / 378.5 | 1,313.1 / 1,301.7 / 1,065.8 | 206.5 / 202.3 / 46.4 |
| 4 KiB | 4 | Read | 33.8 / 35.1 / 44.0 | 368.3 / 357.8 / 292.5 | 987.3 / 980.3 / 917.2 | 145.4 / 139.2 / 41.0 |
| 512 B | 1 | Append | 1.2 / 1.2 / 1.0 | 305.4 / 339.0 / 395.7 | 839.5 / 882.6 / 942.1 | 364.2 / 352.5 / 59.8 |
| 512 B | 1 | Read | 1.8 / 1.8 / 1.3 | 176.9 / 166.6 / 290.9 | 705.2 / 720.0 / 764.4 | 237.6 / 223.3 / 53.3 |

With default polling, the measured 4 KiB QD1 changes relative to the baseline were Append -11.8% at P50 and +1.5% at P99, Read -15.3% at P50 and +5.8% at P99.

At 64 KiB QD1, default Append throughput fell from 107.8 to 101.2 MiB/s and P99 rose 5.4%. The sampled mean page work per request changed from 4.35 to 4.45 µs and the median of the trial means for submission through callback moved from 450 to 424 µs. Sampling at 1/64 does not identify the cause of the P99 difference. [Stage measurements](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/stages.csv)

On the same final binaries, enabling completion events changed 4 KiB QD1 CPU per operation from Append 377.5 to 68.4 µs, Read 229.1 to 53.4 µs. The primary series ran on a shared KVM host, and the disk completion latency varied across runs. The differences are measured for that host. Native NVMe passthrough requires separate measurements.

Across 82,080 optimized default operations of 4 KiB and 64 KiB, the runner recorded one business RPC and one SPDK data submission per operation and zero admission retries. With 1,024 successive 512-byte Appends, copying into the tail cache fell from 2,083,860 to 503,680 bytes per trial (75.8% less). Across the optimized Reads the page-copy counter stayed at zero. A partial-page Append still copies its published first-page prefix. TCP kernel copies are outside these counters.

### Single-request latency

In each configuration one producer on one TCP connection issued an Append, then later a Read of the same 4 KiB range. One call per operation carried `force_log=1`. The other calls used ordinary timing. The measurements below are individual calls. The client measurement includes the SDK bridge, TCP, server, caller resumption and benchmark verification of the Read. The server starts at the first header bytes and logs just before sending its reply. Nested server stages overlap. [SDK and server lines with matching IDs](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/single-request.log)

| Owner mode | Operation | Trace ID | Client µs | Server µs | Device submission through callback µs | IO queue µs | Resume µs | Page work µs |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Default polling | Append | 201 | 301.7 | 227 | 218 | 0 | 1 | 1 |
| Default polling | Read | 601 | 971.8 | 867 | 861 | 0 | 1 | 1 |
| Completion events | Append | 201 | 341.0 | 249 | 239 | 0 | 2 | 1 |
| Completion events | Read | 601 | 188.8 | 137 | 131 | 0 | 1 | 1 |

### CPU flame graphs

Linux `perf` sampled user CPU at 999 Hz with 8 KiB DWARF stacks. Each process appended and read 12,000 × 4 KiB with QD1, the owner on CPU 8 and clients on CPUs 9–11. The graphs include the SDK, server and process initialization. Their widths show shares within each recording. The baseline had 2,387 self samples in `photon::thread_yield`, 1,521 in `photon::idler` and 1,330 in `spdk_get_ticks`, together 65.3% of user samples. Those same functions accounted for 65.0% with optimized default polling. With completion events the entire run recorded 749 user samples. Hardware CRC32C across the Client and Server binaries accounted for 49 (6.5%). All three recordings reported zero lost samples. Kernel work and disk waits do not appear on these graphs. [Baseline flame graph](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/cpu-before.svg) · [Optimized default flame graph](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/cpu-default.svg) · [Completion events flame graph](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/cpu-events.svg)

The first event-driven build lowered CPU use but raised median QD1 4 KiB Append latency from 281 to 312 µs on this host. Sampled submission-to-callback time rose from 267 to 345 µs. After removing extra submission and dispatcher wakeups, a second five-pair comparison still measured a QD1 latency penalty at 4 KiB, alongside better four-channel throughput. This led to retaining polling as the default and making completion events a startup option. [First event-driven trials](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/first-event-trials.csv) · [Second event-driven comparison](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/event-comparison.json)

### Healthy scan and repair

The scrub test uses a standalone production server, a 32 MiB sealed scan target, a foreground 4 KiB Read on another Chunk and a 4 KiB Append on a third. Each worker has one outstanding request. The runner checks returned data and reads back every acknowledged Append. Within each pair it alternates four seconds with the sweep disabled and four seconds with the sweep enabled. It records the number of pages inspected during that interval.

In the baseline with 32 pages per 10 ms tick, enabling scrub raised foreground Read P99 from 1,022 to 1,224 µs and Append P99 from 998 to 1,219 µs across five pairs. A three-pair scan-quantum comparison on the same event-driven binary reduced the minimum completed sweep work per four-second interval from 11,486 to 2,991 pages. With eight pages the owner schedules up to 32 KiB per tick. At that rate an 8 TB decimal disk containing only live data would require at least 28 days for a full healthy sweep. Known damage is selected independently of completing that sweep. [Original five pairs](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/scrub-baseline-32.json) · [32-page run](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/scrub-event-32.json) · [8-page run](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/scrub-event-8.json)

On the final default binary, five on/off pairs measured Read P99 1,078 → 1,174 µs (+8.9%), Append P99 1,057 → 1,142 µs (+8.1%), and combined IOPS 3,801 → 3,646. Enabled intervals scanned 2,951–3,000 pages per four seconds with 0 bandwidth deferrals. These are medians across five pairs on shared storage. [Final default scrub pairs](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/scrub-default.json)

Repair bandwidth covers donor IO and transfer, target IO, verification and scrub. It defaults to 128 MiB/s per process. EC reconstruction yields between bounded batches and each target disk admits one repair at a time. Repair control and pinned source reads have their own admission accounting. They share CPU, disk queue and DMA with foreground IO. The foreground benchmark above measures a healthy sweep. The separate repair benchmark exercises mirror and EC work. [Repair and scrub limits](../publish/replica-repair.md) · [Repair performance](chunkserver-repair.md#sealed-page-repair)

#### Foreground traffic during an active repair

Separate production target and source processes used CPUs 13 and 12. Each pair of measurements timed a 4 KiB foreground Read on an independent target Chunk for a 350 ms baseline and then for the duration of a full replacement. A mirror provided 128 MiB + 19 B. For EC(6,3), the target reconstructed 8 MiB + 19 B from six shards. Source and target verified the repair, including the final bytes and the selected instance after restart. The target budget includes receive, write and verification. The source used its default 128 MiB/s budget. Each row is one trial. [Repair samples, CPU placement and binary hashes](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-foreground-io/active-repair.json)

| Target budget MiB/s | Window pages | Repair | Repair seconds | Foreground Read P99 alone → during repair, µs |
|---:|---:|---|---:|---:|
| 128 | 1024 | Mirror, 128 MiB + 19 B | 4.73 | 1,142 → 1,603 |
| 128 | 1024 | EC(6,3), 8 MiB + 19 B | 1.41 | 1,185 → 1,452 |
| 64 | 1024 | Mirror, 128 MiB + 19 B | 6.65 | 1,165 → 1,530 |
| 64 | 1024 | EC(6,3), 8 MiB + 19 B | 1.23 | 1,224 → 1,440 |
| 128 | 16 | Mirror, 128 MiB + 19 B | 3.47 | 1,037 → 2,351 |
| 128 | 16 | EC(6,3), 8 MiB + 19 B | 0.84 | 1,344 → 1,992 |

An active whole repair increased foreground tail latency in the default configuration. The bandwidth ceiling controls aggregate traffic. Disk queueing and EC work still share the owner with foreground requests. The eight-page scan step and the per-disk limit of one active repair bound the amount of work the maintainer starts at once. An earlier test harness run skipped the mirror measurement. The runner now checks that every configured mirror, EC and crash scenario completed. The table uses the reruns with all requested cases present.

### Reproduction

Run the baseline and optimized binaries in alternating order using a fresh output directory for each trial. The use of one private Chunk per worker keeps offsets deterministic. Each read compares its payload with the original bytes. The native benchmark uses a volatile lifecycle fixture. The scrub comparison uses a separate production server and its persistent journal.

```sh
taskset -c 12-15 python3 tests/benchmarks/run.py chunkserver \
  --build-dir "$build" --backend spdk-aio --data-dir /data00/tmp \
  --mode chunks --bytes 4096 --threads 1 --channels 1 --iterations 3000 \
  --trials 1 --warmup 0 --output "$trial"

taskset -c 12-15 python3 tests/benchmarks/run.py chunkserver \
  --build-dir "$build" --backend spdk-aio --data-dir /data00/tmp \
  --mode scrub --scrub-pages 8 --trials 5 --warmup 1 --output "$scrub_trial"

taskset -c 8-11 python3 tests/benchmarks/run.py chunkserver \
  --build-dir "$build" --backend spdk-aio --data-dir /data00/tmp \
  --bytes 4096 --threads 1 --channels 1 --iterations 400 \
  --force-trace-one --trials 1 --warmup 0 --output "$trace_trial"
```

To repeat the repair measurements, set `--mode repair --repair-mib 128 --ec-shard-mib 8 --repair-foreground read --trials 1 --warmup 0` and use the target rate and window from the table with `--repair-io-mib-per-second` and `--repair-window-pages`. The archived run with foreground Append used smaller replicas and read back every successful foreground write.

To reproduce the graphs, create an empty image directory for each binary and use the same Client library as that binary. The FlameGraph script revision is recorded with the results.

```sh
taskset -c 8-11 perf record -e cpu-clock:u -F 999 --call-graph dwarf,8192 \
  -o "$trial/perf.data" -- "$build/chunkserver_bench" --directory "$empty_disk" \
  --backend spdk-aio --mode chunks --channels 1 --threads 1 --bytes 4096 \
  --iterations 12000 --metrics-output "$trial/stages.csv"
perf script -i "$trial/perf.data" | "$flamegraph/stackcollapse-perf.pl" \
  | "$flamegraph/flamegraph.pl" > "$trial/cpu.svg"
```

<a id="spdk-aio-64k"></a>

## bd095cf working tree · Sustained throughput of 64 KiB Append and Read

Measured on 2026-11-22.

On 2026-11-22 (Beijing time), the production storage path was SDK → local TCP → ChunkServer → spdk blob → SPDK AIO. With the default limit of 32 outstanding device requests, 4 concurrent calls sustained 171.1 MiB/s writes and 167.7 MiB/s reads. These were 98.0% and 99.1% of the respective peaks in this concurrency sweep. Throughput counts user bytes successfully transferred by the SDK. [Results by run](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/trials.csv)

### Concurrency and tail latency

23:09:18 to 23:14:49. Preheat once under each condition, then perform five rounds of testing. The median values for each item are calculated based on five rounds of data. The P99 values are calculated for each individual call using the SDK. Each thread uses a separate Chunk, with at most one ongoing call per thread. All threads share the same SDK. The number of connections is equal to the number of threads. In each round, data is first appended, then read back in order. Within the same Chunk, data is read in ascending order of offset. Multiple threads can operate concurrently on different Chunks. [Concurrent scanning drive](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/sweep.py)

| SDK concurrency | Device in-flight limit | Append MiB/s | Read MiB/s | Append P99 ms | Read P99 ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 32 | 98.5 | 107.7 | 1.30 | 1.12 |
| 2 | 32 | 136.1 | 155.3 | 1.64 | 1.54 |
| 4 | 32 | 171.1 | 167.7 | 2.74 | 2.72 |
| 8 | 32 | 171.6 | 168.7 | 6.05 | 5.88 |
| 16 | 32 | 171.5 | 168.6 | 11.17 | 11.20 |
| 32 | 32 | 172.5 | 168.8 | 19.76 | 19.69 |
| 64 | 32 | 174.6 | 169.1 | 37.11 | 35.67 |
| 64 | 64 | 174.8 | 168.9 | 38.98 | 38.10 |

When fixing 64 SDK calls, the maximum in-transit capacity of the device increased from 32 to 64, and the observed peak value also increased from 32 to 64. The write throughput only increased by 0.1 MiB/s, while the read throughput decreased slightly. Previously, with 32 concurrent processes, a 64 MiB short test recorded a write throughput of 204.7 MiB/s. This time, with the same number of concurrent processes, the write throughput increased to 512 MiB/s, and the write throughput was 172.5 MiB/s. Capacity planning is more suitable for using stable values under long-term loads. [Previous short loads](storage-engines.md#io-uring-submit-timing) · [This round of data per batch](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/trials.csv)

### Bytes written and validation

At concurrency 32, each run issued 8,192 Appends and wrote 512 MiB of user data. The spdk blob received 545.75 MiB in one data submission per Append, for 1.066× byte amplification. SDK throughput of 172.5 MiB/s for writes and 168.8 MiB/s for reads corresponds to about 183.9 and 179.9 MiB/s at the spdk blob. Earlier direct Photon file I/O on the same mount measured 181.4 MiB/s writes and 179.8 MiB/s reads at 68 KiB with Linux AIO and QD32. The SDK and file API count concurrency at different layers. [Bytes by run](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/trials.csv) · [Direct I/O baseline at a similar size](storage-engines.md#io-uring-queue-depth--direct-file-io-with-photon)

Concurrent scanning uses the same process's SDK and server. Data is transmitted through real TCP, RPC verification, page verification, and spdk blob. The lifecycle journal is implemented using memory testing. Each condition uses newly created and pre-allocated images and Chunks. Operations such as creation, formatting, and closing are performed outside of timing constraints. In the formal round, each condition transmits 128 MiB (1 concurrency), 256 MiB (2 concurrency), or 512 MiB (4 to 64 concurrency) per round. The order of conditions is randomized in each round. The formal round completes 276,480 appends and an equal number of reads. Subsequent read-back comparisons are successful. Both operations involve one RPC per transaction and one data submission. The recorded Busy retries, IO errors, and staging copy bytes are all zero. [Benchmark implementation](../../tests/benchmarks/chunkserver_bench.cc) · [Complete commands and logs](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/observations.tar.xz)

<a id="spdk-aio-64k--retest-in-independent-processes"></a>

### Retest in independent processes

The official ChunkServer executable file, a real journal, and chunk meta checkpoints with a 60-second cycle are used. The SDK and CS operate in two separate processes. By default, a 1 GiB process budget allows for 18 connections, with a maximum of 32 devices. Each chunk is pre-allocated 128 MiB, and each calling thread can continuously append 2,048 entries, then read back each byte. Three rounds of testing were conducted with 8/16 concurrency, followed by three rounds of independent testing. Three more rounds were conducted with 4/18 concurrency. The median values from the first group of three rounds for 8/16 concurrency, and from the boundary group for 4/18 concurrency, were used. With 18 concurrent processes, 2.25 GiB of data was transferred per round and per stage.[First group](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/production-trials.csv) · [Duplicate groups](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/repeat-trials.csv) · [Boundary Group](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/boundary-trials.csv)

| SDK concurrency | Append MiB/s | Read MiB/s | Append P99 ms | Read P99 ms |
|---:|---:|---:|---:|---:|
| 4 | 167.6 | 166.5 | 2.77 | 2.78 |
| 8 | 168.3 | 166.4 | 6.18 | 5.83 |
| 16 | 168.3 | 166.7 | 11.62 | 11.46 |
| 18 | 168.2 | 166.8 | 13.11 | 12.82 |

Three groups wrote and read back a total of 26.25 GiB of official samples. The driver verified the local instances of each append operation, assigned the starting point, and returned EOF. It also checked the length and content of each read operation. There were no business errors on the server side, transmission errors, RPC CRC failures, or connection rejection counts. The first formatting of the test image took longer than the read and write timing. The log showed a prompt indicating a wait for formatting metadata callbacks. [Independent SDK Driver](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/sdk_load.cc) · [Server-side Logs](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/observations.tar.xz)

### Environment and reproduction

Local main baseline bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63 has been modified in the working area. Clang 16.0.6, libc++, Release, jemalloc, and SPDK v25.09 are used. The KVM 32 vCPU system runs on Linux 5.15.120. /data00 is an ext4 file system mounted on virtio-blk /dev/vdb. O_DIRECT is enabled for all actual data files. The disk is managed by CPU 8, while the SDK processes are allocated to CPUs 9–15. Auxiliary threads for independent services are running on CPUs 16–17. Read and write operations were measured in stages. Mixed workloads, power failure persistence, and direct NVMe access were not tested. All measurements were taken between 23:09 and 23:25 Beijing Time.[Run List and Binary Fingerprint](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-aio-64k/run.json)

Use Release builds with SPDK enabled in the root directory of the repository. The following parameters are used: BUILD is the BUILD directory, OUT is the existing private output directory, and SCRATCH is the temporary data disk directory. You can customize the installation location of libc++ by referring to the CMake compilation and linking parameters in the list.

```sh
git archive 02ffad2431f4a4ec7e44169ccdf2b915c328748d:tests/benchmarks/results/2026-11-22-aio-64k \
  sweep.py sdk_load.cc standalone.py | tar -x -C "$OUT"
REC="$OUT"
python3 "$REC/sweep.py" "$BUILD/chunkserver_bench" "$OUT/sweep" --scratch "$SCRATCH"
clang++-16 -std=c++20 -stdlib=libc++ -O2 -pthread -Iinclude "$REC/sdk_load.cc" \
    -L"$BUILD" -Wl,-rpath,"$BUILD" -lkytestore_client -o "$OUT/sdk-load"
python3 "$REC/standalone.py" "$BUILD/kytestore_chunkserver" "$OUT/sdk-load" "$OUT/regular" --scratch "$SCRATCH"
python3 "$REC/standalone.py" "$BUILD/kytestore_chunkserver" "$OUT/sdk-load" "$OUT/boundary" --boundary --scratch "$SCRATCH"
```

<a id="expected-offset"></a>

## c32eb6d baseline and candidate · Foreground I/O with mandatory Append offsets and authoritative sealing

Measured on 2026-11-21.

2026-11-21, Beijing time. The baseline is a Release that was independently exported and rebuilt from `c32eb6d`. The candidate is the current workspace on the same baseline. Both sides have disabled fault injection and coverage testing. The same set of Photon, SPDK, and jemalloc are used. In each round, an independent SPDK blobstore AIO image is created in `/data00/tmp`. The benchmark verification activity image uses O_DIRECT for descriptors.

The execution chain is C++ SDK → C ABI → ClientCore → native TCP → ChunkServer → spdk blob. In the `chunks` mode, each of the 4 producers writes one Chunk, with 2 Client connections. The aggregate limit is 64, and the process is bound to cores 0–7. Each round has 4 KiB, resulting in 1,536 Append operations and 1,536 byte-by-byte verification Read operations. For 1 MiB, there are 96 operations per round. Each size is preheated once, followed by five groups of operations in alternating order. The median values for each round are shown in the table. The device submission count is the SPDK count during the benchmark collection window. The lifecycle is implemented using benchmark memory, and the synchronization time for Seal operations is not measured in the table.

| Request | Baseline / candidate (MiB/s) | Baseline / candidate P50 (µs) | Baseline / candidate P99 (µs) | Submissions per run, baseline / candidate |
|---|---:|---:|---:|---:|
| 4 KiB Append | 11.68 / 11.79 | 1,294.32 / 1,268.66 | 2,115.01 / 2,170.69 | 1536 / 1536 |
| 4 KiB Read | 16.78 / 17.32 | 853.11 / 835.56 | 1,696.32 / 1,651.38 | 1536 / 1536 |
| 1 MiB Append | 188.07 / 188.59 | 22,328.50 / 22,319.40 | 23,369.20 / 23,774.80 | 480 / 480 |
| 1 MiB Read | 178.72 / 178.78 | 22,363.20 / 22,325.90 | 23,613.30 / 25,121.60 | 480 / 480 |

4 KiB Append: The throughput increased by 0.9%, and the p99 time decreased by approximately 56 µs. 1 MiB Append: The throughput increased by 0.3%. The number of normal write submissions for both sizes was the same. The p99 time for 1 MiB Read increased from 23.61 ms to 25.12 ms, with only 96 read samples per round. This recording is an end-to-end observation, and there is not enough data to attribute the difference in endlag to a single module.[Five sets of raw data](samples/chunkserver-io/expected-offset-samples.csv)

| Binary SHA-256 | Baseline | Candidate |
|---|---|---|
| chunkserver_bench | `de53f3c2740cf337fe15ef69694955da963c76d3bfe56a00691826aeee52ad44` | `220ca46f7bc60dd60b16ae9d91a37f318a2046ab049ac8caa1d4824d71f7cc2a` |
| libkytestore_client | `4670ef1c1ff5b1dbb15d506ddbd50d6871f353aec6f873a20babe9c085189266` | `a14f117c8aaf2075f45e47755d2203bd03bb216ff0571a01bdbc5aa6606dcbee` |

In subsequent rounds, a new empty directory is specified for `--directory`. Each size alternates between two builds, and their respective shared library directories are added to LD_LIBRARY_PATH.

```sh
taskset -c 0-7 "$BUILD/chunkserver_bench" --backend spdk-aio --directory "$EMPTY_AIO_DIR" \
  --mode chunks --threads 4 --channels 2 --batch 64 --bytes 4096 --iterations 384
# Use --bytes 1048576 --iterations 24 for the 1 MiB cases.
```

<a id="chunk-costs"></a>

## 9b64a11 working trees and recorded binary hashes · Checkpoint, allocation and restart costs

Measured on 2026-11-19.

The experiment on that day used multiple builds. The groups with Git parent commits were recorded under `main@9b64a11bd64728d18d545a1071ff3d5257b6014b`, and their uncommitted changes were modified to the baseline. Only the groups with binary fingerprints are listed in a separate column in the table. The page size, payload, and metadata format are all based on the version being tested at that time.

| Scenario | Revision, workload and results | Raw records |
|---|---|---|
| Maintenance alongside mixed foreground I/O | For the same C Client, there are two data threads, with a total of 16,360 B of PWrite/ReadInto operations being performed in parallel, interspersed with Create/Seal/Delete tasks. The scheduling reform involves 3 rounds per group for 8 seconds each, while the task migration involves 4 rounds per group for 10 seconds each. The read P99 time under a 100 ms checkpoint for the latter method is changed from 1.686 to 1.908 ms. | [Scheduler revision and timings](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-19-maintenance-scheduler/summary.json) · [Task migration revision and timings](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-19-maintenance-jobs/summary.json) |
| Concurrent checkpoint and journal operations | Measure frequent snapshots, prefix pinning and background compaction separately. In the benchmark with 1 million metadata records, median snapshot time was 736.786 ms. The capture critical section took 1 µs. Of 405 journal appends overlapping the snapshot, 404 completed while it was in progress. | [Same-disk comparison with snapshots on and off](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-chunk-meta-checkpoint.json) · [Journal prefix](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-journal-prefix.json) · [Concurrency changes, revisions and samples](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-journal-cutover.json) |
| Small writes, tail-page reuse and first-write cost | Single physical tracking service SHA-256 prefix `a00abe3b675a`, 4,090 B of valid payload per page. In the current format, the 4 KiB Append operation on the hot tail page requires 8,192 B of mirror write. A cross-cluster commit can be broken down into two mirror writes. The A/B tail page also includes details on round-trip latency, replication bytes, and initial write overhead. | [System call traces](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-small-write-io.json) · [Tail-page reuse](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-tail-cache.json) · [First spdk blob write](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-spdk-blob-writes.json) |
| Thick and thin allocation and the header page | 128 MiB Chunk, 3 rounds, each transaction of 65,440 B per single worker. When encountering a new 1 MiB cluster for the first time, the thickness/thin allocation P50 values are 943.0 / 1,275.6 µs. Additionally, 36 Chunks are created per single concurrency, with the Create P50 values being 4.05 / 3.91 ms. | [Allocation strategy and product](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-thin-cluster-allocation.json) · [Actual I/O of header page and journal](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-chunk-header.json) |
| Recovery scan | 32 chunks, each with varying thicknesses, 64 pages per batch. The actual scanning of 4,176 pages yielded median times of 52.653 ms, 15.685 ms, and 15.202 ms for depths of 1/8/32. The service fingerprint is `c3befe87a71e`. Additionally, paired recoveries were performed for different EOFs and scanning directions of 128 MiB chunks. | [Parallelism and nine-sample strategy](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-recovery-parallelism.json) · [Recovery direction comparison](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-append-recovery.json) · [128 MiB measured value and extrapolation of 8 TB capacity](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-19-128mib-recovery.json) |

<a id="client-and-crc-provenance"></a>

## aff76b80 and related builds identified per row · Single-node build and workload provenance

Measured on 2026-11-17.

The Git parent commit for the client parameter scanning, wire v3 CRC, and hierarchical dotting experiments is `aff76b80c418c635d5ebea9f741352868b374512`. There are multiple uncommitted implementations on the same parent commit, and the complete SHA-256 hashes of the tested binary and actual client shared libraries are saved for each group of provenance. The unified driver recording time is from 13:01:49 to 13:01:55 Beijing time. Other entries are archived according to the retention dates.

| Scenario | Revision and conditions | Representative result and record |
|---|---|---|
| Allocators, DMA, and hierarchical I/O | GCC 12.2 Release, jemalloc 5.3.0, SPDK malloc, single stream, three independent processes per group. Compare one page each time with up to 64 pages and reuse DMA. The early CSV files did not include an executable file SHA. | The median value of 64 KiB SDK Append is 777.3 → 1,301.0 MiB/s.[Detailed report](chunkserver-memory.md#single-node-performance) · [Per-layer and allocator CSV](https://github.com/royguo/kytestore2.0/tree/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-spdk-memory) |
| Client concurrency and automatic batching | SPDK malloc supports multiple callers, single/multiple chunks, and allows for changes in channels and batches. The initial, parameter-setting, and final benchmark SHA-256 prefixes are `bd33a449c09e`, `e556dd2f2396`, and `5a63f49ca776` respectively. | The throughput and latency for each round are retained according to the parameters. Two failed runs are used for access and directory capacity diagnostics.[Initial](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-concurrency/provenance.json) · [Parameter tuning](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-tuned/provenance.json) · [Final CSV](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-final/clients.csv) · [Admission rejection](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-admission-failure/provenance.json) · [Capacity failure](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-scale-failure/provenance.json) |
| Shared benchmark driver | Release benchmark fingerprint `727fa9e0b14c`, 64 KiB, 2 channels, 1 round of preheating and 3 rounds of formal measurement | For the file backend, SPDK malloc's cross-chunk and single-chunk operations automatically aggregate commands, parameters, checksums, and results. [file](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-framework/file/manifest.json) · [SPDK malloc across Chunks](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-framework/spdk/manifest.json) · [SPDK malloc with automatic batching](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-framework/auto/manifest.json) |
| Network CRC and algorithm tests | Wire v3: Comparison of the entire read/write path between old and new versions. Another computing benchmark `8213f46def93` executed 512 operations on 1 MiB input. | Single SSE4.2 is 20,919.1 MiB/s, while portable is 353.43 MiB/s. The checksums of both are the same. The report also lists the RPC end-to-end data.[Wire CRC report](checksums.md#rpc-crc-performance) · [RPC artifacts](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-rpc-crc/provenance.json) · [Individual measurements](https://github.com/royguo/kytestore2.0/tree/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/experiments/results/2026-11-17-crc) |
| Client/Server instrumentation overhead | Same parent submission, supporting various versions of the Client library. Comparing older versions, counting only, defaulting to 1/64, full sampling, SPDK malloc, interleaved measurement. | The P99 write latency for single chunk aggregations increased from 2.294 ms in older versions to 2.398 ms for default sampling, and 2.654 ms for full datasets. The difference in write throughput compared to the old CRC scheme is −2.1%. [Client report](observability.md#client-metrics-performance) · [Client samples](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-client-metrics/README.md) · [Server-side cost attribution](observability.md#io-layer-performance) · [Server samples](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-io-layers/README.md) |
| Bounded handle cache | Parent submission `65ad692a3cadef37f40f8f5cdcb44eeb03934d1b` has been modified in the workspace. 32 callers / 2 channels / 32 Chunks, 64 KiB, SPDK malloc | Upper limit for handle size: 256 → 4. Transfer rate: 1,718.91 → 1,610.70 MiB/s. Read rate: 1,919.92 → 1,625.58 MiB/s. [Method, results by run and artifacts](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-scale/README.md) |
| Capacity for a million metadata records | Parent submission `012a24500e4ffd8ac39e00c457ff2e21dd820890` has been modified in the workspace. Independent processes generate and load checkpoints, with 1 warm-up and 3 formal processes. | One million directory entries used 107.271 MiB of active allocations. Median load time with a warm file cache was 145.93 ms. The fixture created metadata records only. [Report](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-metadata/README.md) · [Final revision and settings](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-17-metadata/capacity-final/provenance.json) |

<a id="localkv-and-file-provenance"></a>

## Historical LocalKV and binary-identified builds · LocalKV and file I/O provenance

Measured on 2026-11-16.

These early builds ran on a shared cloud host with a Xeon Platinum 8573C, GCC 14.2 Release, Photon and Linux native AIO. RPC used loopback TCP and data files used overlayfs with O_DIRECT. The original logs for the three isolated tests used UTC. The table shows Beijing time. LocalKV recorded upstream revision `20d248adc42847d7b300b9a0b32cefae2d840f69`. The environment file gives the SHA-256 of the source actually tested. [Environment and source](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-16/environment.txt)

| Beijing time | Scenario and tested revision | Representative result | Report and evidence |
|---|---|---|---|
| 18:27:57–18:30:53 | Hash-based LocalKV and std::map with 100,000 and 1,000,000 entries. SDK file I/O used 1/8/32 connections over three rounds. | At 1 million entries the in-memory index improved from 1.06M to 12.92M ops/s. The file path achieved 12,514 read ops/s with 8 connections. | [Report](local-kv.md#localkv-benchmark) · [Raw summary](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-16/summary.txt) |
| Started at 18:37:21 | Same-host CRC A/B with 4 KiB inputs. RPC benchmark binary SHA-256 prefixes were `b27eebbcf726` and `07bc05a9e2d6`. | SSE4.2 took 0.470 µs per operation (8,303.5 MiB/s). All three implementations produced the same cumulative checksum. | [Report](checksums.md#crc-performance) · [Revision and time](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-16-crc-ab/environment.txt) |
| Started at 18:51:46 | Historical and tail pages of one Chunk, with one writer and multiple readers. Compared serialized reads and writes with read snapshots. RPC binaries were `0895e3c52908` and `c943c4a1a9b2`. | With 8 readers repeatedly reading a fixed historical page, throughput rose from 3,084 to 17,915 ops/s and read P99 fell from 7.261 to 1.255 ms. | [Report](#concurrent-read-performance) · [Revision and time](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-16-read-ab/environment.txt) |
| Same day. The original log recorded only the date. | Native AIO, 4 KiB at QD1. Each mode ran 4,096 operations per round, with three rounds in rotating order. The standalone probe’s commit SHA and binary fingerprint were not recorded. | Median `io_submit` time was 74.8–104.3 µs when extending the file and 13.3–13.4 µs when overwriting initialized extents. | [Report](storage-engines.md#aio-submit-investigation) · [Sample CSV](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/aio-submit-20261116.csv) · [Scheduling counts](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/aio-submit-rusage-20261116.log) |

The companion Photon ownership check traced 378 submissions and completions to identify which thread ran each part of the RTC path. [Thread ownership checks](storage-engines.md#photon-owner-audit)

<a id="concurrent-read-performance"></a>

## Binaries 0895e3c52908 and c943c4a1a9b2 · Concurrent reads and a single writer on one Chunk: isolated A/B tests

Measured on 2026-11-16.

Archived on 2026-11-16. Tested builds, media and raw measurements are identified in the [build record](#localkv-and-file-provenance)

This round focuses on the latest business model: **Single Chunk is usually written sequentially by a single path. The focus is on improving the ability to read multiple Chunks simultaneously, and ensuring that the reader does not wait for the entire Chunk to be written when the writer is waiting for IO.** We will not continue to optimize multi-write competition.

### Changes under test

- Before: The new hash LocalKV and accelerated CRC have been adopted. The Server uses the same per-Chunk Photon mutex for serializing read and write operations.
- After reading, the writer mutex is not acquired. The length of the published data is captured first, and the old tail required is copied before any historical page IO yield occurs. The writer retains the old tail and waits for the old tail pages that are in transit and not yet protected to be read before overwriting the physical tail page. The waiting direction is such that the writer waits for the old readers, not the reader waiting for the writer.
- Tail snapshot prevents the writer from filling up/overwriting old tail pages, and when the reader verifies data at the old length, it may encounter inconsistent pages. If a failure/fence occurs, an error will be reported externally, and no partial successful data will be returned.
- Page format, CRC algorithm, SDK protocol, Photon owner, and IO backend remain unchanged. There is no request-by-request metadata synchronization, nor is there any additional persistent ACK guarantee.

### Correctness checks

The independent release of the full set of **12/12 passed**. In `photon_read_snapshot_test.cc`, GateFS is used to deliberately pause IO, rather than relying on random scheduling to potentially overwrite competitors:

1. After the old 2048B tail is filled by the writer, the next page writing is paused. The old range reader must return correct data before the writer finishes.
2. When the writer is loading old tail data, the later reader can still complete first.
3. When the reader is in transit and reading an old tail, the writer waits for it to be protected before overwriting. The tail containing the tail is pinned before the read operation on the historical page IO.
4. Concurrent write failures/read verification failures will trigger a fence, and the old reader cannot bypass the effective fence, nor can the old state be reverted to the new length.
5. RPC layer 16 connection read proves that there are multiple concurrent file reads, not just a memory interface without locks.

There were a total of 72 performance A/B tests. **1,020,000 requests were all successful, including 984,000 reads and 36,000 writes, with 0 conflicts and 0 unexpected errors.** The content was verified byte by byte, and the final length matched the successfully added quantities. The benchmark limited owner trace check passed. Evidence of actual CQ thread ownership can still be found in [Dedicated audit](storage-engines.md#photon-owner-audit).

### Method and scope

The experiment is conducted in a setup of three cycles, with AB/BA/AB sequences. Other engineering threads are paused during compilation/testing. The release version uses GCC C++20, O_DIRECT, and Photon epoll/native AIO. The SDK/Server TCP loopback remains within the same process and owner. The host's CPU/disk resources and cache are uncontrollable, and this is not a test at the physical server's limit.

Each use case has a new Chunk, with a pre-written size of 64KiB, 4096B per request, and 1000 requests per connection.

| Test case | Read range | I/O pattern and notes |
|---|---|---|
| history | Fixed offset=0 | Two complete historical physical pages. Before/after same |
| tail | Fixed offset=61440 | One complete historical page + 96B hot tail. No writer |
| one-writer | 1 writer added, 1/8/32 readers with fixed offset = 0 | Historical page read pattern unchanged; 2/9/33 connections |
| one-writer-tail | 1 writer added, 1/8/32 readers reading the last 4096B before the current client knows the ACK length | Dynamic offset. Verifying the original s prefix with the added a content |

In the dynamic tail scenario, the access policies are the same before and after, but the scheduling timing changes the proportion of requests corresponding to the tail page and cache hits. **Not exactly the same physical IO trajectory for each request** Therefore, pure read history operations and one-writer fixed history areas are more suitable for isolating the benefits of the concurrency mechanism. The dynamic tail is used to verify the consistency between the actual access policies and the data.

Each connection is a closed-loop with a fixed number of requests. The completion times of reader and writer may differ within a limited period. Mixed throughput refers to the total number of requests per entire window, not the read/write QPS that stabilizes at saturation until an infinite duration. The CPU includes SDK, Server, CRC, content verification, and coroutine scheduling; 100% equals one core. RSS is the peak value of the process lifecycle.

The result is the median of three times. P99/p999 are the medians of the percentiles for each run, not the combined histogram. A single reader has only 1000 samples, so p999 is close to the maximum value and cannot be used as part of the SLA.

Reproduction

```sh
tests/experiments/archive/run-reader-ab-bench.sh BEFORE_BUILD AFTER_BUILD OUTPUT_DIR
python3 tests/benchmarks/summarize.py OUTPUT_DIR/before
python3 tests/benchmarks/summarize.py OUTPUT_DIR/after
```

The archive contains the environment, binary fingerprint and original CSV. [Read comparison samples](https://github.com/royguo/kytestore2.0/tree/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-16-read-ab)

### Read-only results

| Read range | Readers | Successful ops/s, before → after | Factor | Read P99 (ms), before → after | Read P99.9 (ms), before → after |
|---|---:|---:|---:|---:|---:|
| history | 1 | 4,347 → 5,039 | 1.16× | 1.200 → 0.694 | 2.580 → 1.559 |
| history | 8 | 3,084 → 17,915 | 5.81× | 7.261 → 1.255 | 22.123 → 2.277 |
| history | 32 | 3,237 → 12,158 | 3.76× | 18.588 → 5.709 | 73.562 → 8.147 |
| tail | 1 | 8,572 → 9,142 | 1.07× | 0.886 → 0.489 | 1.511 → 1.067 |
| tail | 8 | 6,053 → 30,829 | 5.09× | 3.766 → 1.167 | 17.814 → 2.507 |
| tail | 32 | 6,830 → 30,293 | 4.44× | 11.130 → 3.320 | 31.976 → 5.129 |

### One writer with multiple readers

Here, the number of writers is fixed at 1. The number of readers does not include writers. The throughput is calculated as the total number of successful read and write requests.

| Read range | Readers | Total successful ops/s, before → after | Factor | Read P99 (ms), before → after | Read P99.9 (ms), before → after | Write P99 (ms), before → after |
|---|---:|---:|---:|---:|---:|---:|
| one-writer | 1 | 2,955 → 5,954 | 2.02× | 2.539 → 1.273 | 3.561 → 3.447 | 2.460 → 1.272 |
| one-writer | 8 | 2,873 → 11,039 | 3.84× | 8.675 → 1.954 | 16.903 → 2.747 | 8.500 → 1.177 |
| one-writer | 32 | 3,690 → 19,654 | 5.33× | 20.397 → 4.577 | 27.623 → 7.721 | 20.207 → 3.841 |
| one-writer-tail | 1 | 3,194 → 6,024 | 1.89× | 3.178 → 1.275 | 7.300 → 2.663 | 3.187 → 1.614 |
| one-writer-tail | 8 | 5,180 → 12,096 | 2.34× | 4.362 → 3.170 | 27.514 → 5.157 | 4.195 → 3.846 |
| one-writer-tail | 32 | 4,532 → 22,128 | 4.88× | 16.796 → 5.405 | 95.942 → 7.651 | 17.188 → 6.761 |

The number of writes to p999 and the number of successful writes are detailed in the CSV file. The reader does not hold a lock on the entire chunk, so the writer does not need to wait for the entire historical area to be read. However, both parties still compete for the same disk and the owner's CPU. **Not waiting for software write locks does not mean that read latency is completely unaffected by write I/O.**

### CPU, memory and contention

| Test case | CPU %, before → after | Peak RSS (KiB), before → after |
|---|---:|---:|
| history, 8reader | 23.7 → 58.5 | 4,408 → 4,412 |
| history, 32reader | 28.0 → 58.2 | 6,200 → 6,460 |
| tail, 32reader | 38.7 → 82.4 | 6,196 → 6,460 |
| one-writer, 32reader | 29.4 → 70.3 | 6,456 → 6,716 |
| one-writer-tail, 32reader | 40.9 → 72.6 | 6,456 → 6,712 |

Concurrency advancement allows the owner to switch from waiting for a single serial I/O to handling more ongoing I/Os. An increase in CPU utilization does not mean that each request becomes more expensive. Data still does not support unlimited increase in concurrency:

- The throughput of 32 readers in the new history was **20.22k, 12.16k, 10.07k/s**, with fluctuations of about 2 times. The median value was even lower than 8 readers. The original data is retained; 8 or 32 cannot be considered as the optimal values for production.
- When the number of readers increases from 8 to 32, the throughput remains roughly the same. The p99 value increases, indicating that it is necessary to control the in-flight I/O and queuing length.
- In write-many-read scenarios, there is competition between CPU and disk for submission/completion delays. In some hybrid cases, the total throughput is higher than in pure read scenarios, which does not prove that "writing can improve reading." The completion stages of different requests, dynamic tail hits, and cloud disk noise all affect short-term measurements.
- The OS voluntary/non-voluntary context-switching has been recorded, but it does not represent the count of photon fiber switching. It does not indicate requests being migrated to other OS threads. No perf/ptrace sampling has been obtained, so an exact percentage of unmeasured hotspots cannot be provided.

### Conclusions and next steps

In this round, two independent facts have been verified: **Deterministic testing demonstrates that when write I/O is suspended, the old range reader can return first. The read throughput/ latency in the real SDK link is significantly improved compared to the serial model of the entire chunk.** The business model with a single Chunk and single Writer does not require further optimization for multi-Writer competition.

The next step should continue to maintain the current layout and the semantics without read-write mutual exclusion. Test controlled IO depth/batch continuous page IO, long-term operation with a large working set, and independent client processes. Pay special attention to read p99/p999 and writer progression, and avoid filling the disk queue with excessive read concurrency.
