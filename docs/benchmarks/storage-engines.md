# Disk and storage engines

fio device baseline, SPDK AIO, native submission, io_uring and physical completion. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| 9a03baa to 6a2bde9 | [Three ChunkFS I/O engines on one node](#chunk-io-engines) | 2026-11-22 |
| bd095cf working trees | [ChunkServer file, SPDK AIO and io_uring paths](#file-spdk-aio-uring) | 2026-11-22 |
| bd095cf working trees | [io_uring under high concurrency](#io-uring-queue-depth) | 2026-11-22 |
| bd095cf working trees | [Effect of io_uring submission timing on ChunkServer](#io-uring-submit-timing) | 2026-11-22 |
| bd095cf working tree | [Server-side I/O latency for single-flight 4 KiB Append](#server-io) | 2026-11-22 |
| fio 3.33, guest device baseline | [Direct I/O size and queue-depth sweep](#device-fio) | 2026-11-19 |
| Standalone AIO probe, source revision unrecorded | [Native AIO submission latency investigation (2026-11-16)](#aio-submit-investigation) | 2026-11-16 |
| Instrumented Photon build, source revision unrecorded | [Photon request ownership audit](#photon-owner-audit) | 2026-11-16 |

<a id="chunk-io-engines"></a>

## 9a03baa to 6a2bde9 · Three ChunkFS I/O engines on one node

Measured on 2026-11-22.

2026-11-22, Beijing time. On this machine, it is recommended to continue using SPDK AIO for production images. A continuous load of 64 KiB with 4 SDKs concurrently is close to the throughput platform. During the long-term testing with a load of 4 KiB and 16 concurrent processes, all three engines achieved a write throughput of approximately 40 MiB/s and a read throughput of 39 MiB/s. The advantage of Photon's direct file access is that the server only requires approximately 0.31 cores under this load, while the SPDK configuration with two polls requires approximately 1 core.[64 KiB continuous load and concurrency curves](chunkserver-io.md#spdk-aio-64k) · [4 KiB continuous load original data](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-chunk-io-engines/sustained-4k-trials.csv)

### Where the engine boundary belongs

`ChunkFS` manages the creation, addressing, Seal, Trim, recycling, and startup checks of physical objects. SPDK AIO and SPDK io_uring use the same spdk blob implementation for these operations. The choice between the two is made during mounting, and regular IO continues to use the existing submission and callback paths. Direct access to directories via Photon changes the naming, allocation, recovery, and space recycling of objects, making it suitable for implementing a standalone ChunkFS. The three combinations share the SDK, TCP RPC, Append acknowledgment, page format and CRC, state machine, journal, and chunk meta checkpoint.[Mounting factory](../../src/service/chunk_fs_factory.cc) · [SPDK block device interface](https://spdk.io/doc/bdev.html)

| Configuration | Physical object and submission mechanism | Selection criteria and use cases |
|---|---|---|
| `spdk-aio` | Each Chunk within an image corresponds to a spdk blob. The Photon disk owner is responsible for submission and harvesting, and SPDK AIO bdev uses Linux AIO. | Production image baseline. Sharing object management with PCIe NVMe path and upper-layer semantics |
| `spdk-uring` | The same set of spdk blobs. The same Photon owner runs the SPDK poller, and bdev immediately attempts to submit io_uring during the read-write queue. | Maintain disk format, compare Linux commit engines separately. Delayed submission until the next poll will result in minor IO performance loss. This branch includes actual FLUSH, strict direct open, and partial commit counts. |
| `photon-uring` | Each Chunk in the directory contains an `O_DIRECT` file. Regular read and write operations are batch-requested on the Photon owner through `iouring_preadv/pwritev`. Aligned pages can be committed in place. | Suitable for evaluating file deployment and CPU costs. Directory item operations and explicit persistent storage use lifecycle-assisted threads. The original paginated libaio file implementation is reserved for UT fixtures. |

The directory scheme also changed the file layout and the Photon's network event engine. Both SPDK schemes share the epoll network interface, making the AIO and SPDK io_uring combination the most suitable for evaluating the benefits of image submission drivers. All comparisons were conducted using independent SDKs and official CS processes, with foreground RPC and CRC overheads included. The previous 359.7 MiB/s performance of Photon was achieved through 8 KiB direct file writing and QD128, measuring the data bytes of the file interface. [Submission timing experiment](#io-uring-submit-timing) · [Direct file IO comparison](#io-uring-queue-depth) · [Photon io_uring interface](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/iouring-wrapper.h) · [Experimental bdev patch](../../cmake/spdk-v25.09-uring.patch)

### Sequential SDK Append and Read

The throughput per cell is in **Append / Read** mode, with the unit being MiB/s. Data is written or read in the order of offset within each Chunk, and concurrent operations occur between Chunks. The six operating sequences of the three engines are each used once, and the median values from six rounds are taken for each engine. The total number of bytes per phase is the sum of all calls in that round. The throughput includes the time taken for generating or verifying data on the SDK side. Delays are only counted within the SDK call interval.[Data in rounds](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-chunk-io-engines/matrix-trials.csv) · [Range and P50, P99 summaries](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-chunk-io-engines/matrix-summary.csv)

| I/O size | SDK concurrency | Per stage | SPDK AIO | SPDK io_uring | Photon file io_uring |
|---|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 8 MiB | 6.5 / 10.5 | 7.6 / 9.4 | 4.2 / 5.0 |
| 4 KiB | 16 | 32 MiB | 73.6 / 84.0 | 74.3 / 82.8 | 76.8 / 134.6 |
| 64 KiB | 1 | 32 MiB | 76.2 / 98.0 | 78.6 / 103.3 | 58.6 / 66.3 |
| 64 KiB | 4 | 512 MiB | 172.3 / 163.6 | 174.3 / 166.0 | 174.5 / 166.3 |
| 64 KiB | 16 | 512 MiB | 185.4 / 166.7 | 182.7 / 166.9 | 182.0 / 167.2 |
| 1 MiB | 4 | 256 MiB | 233.5 / 176.5 | 232.9 / 176.3 | 229.6 / 176.6 |

At 64 KiB and concurrency 4, the three SDK write/read P99 pairs were **2.69 / 2.76 ms**, **2.69 / 2.79 ms** and **2.72 / 2.37 ms**. At concurrency 16, they were **11.57 / 11.16 ms**, **11.52 / 11.21 ms** and **15.80 / 6.99 ms**. A separate production AIO run filled each Chunk with 128 MiB of sequential writes and then read it back. With 4 to 18 concurrent operations, throughput was about 168 / 167 MiB/s. Use the sustained figures for capacity planning and choose concurrency against the workload’s P99 target. [Long-running 64 KiB test in separate processes](chunkserver-io.md#spdk-aio-64k--retest-in-independent-processes)

### Sustained 4 KiB I/O and CPU use

Using 16 Chunks and 16 SDK callers, the number of transactions per person per phase increases from 512 to 8,192, resulting in a total storage capacity increase from 32 MiB to 512 MiB. The engine operates in three rounds of rotation, with each type of engine taking turns as the first, second, and third positions. The CPU usage is calculated by dividing the user-mode and kernel-mode CPU time of the CS process by the wall clock time of the scenario, including the creation of Chunks, two IO operations, and sealing. SDKs and independent kernel worker threads are not included in this calculation. [Round-by-Bandwidth and CPU Seconds](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-chunk-io-engines/sustained-4k-trials.csv)

| Engine | Append MiB/s | Read MiB/s | Append P99 ms | Read P99 ms | Mean CS cores used, median of three runs |
|---|---:|---:|---:|---:|---:|
| SPDK AIO | 39.94 | 38.66 | 2.94 | 2.97 | 1.00 |
| SPDK io_uring | 40.02 | 38.65 | 2.95 | 2.99 | 0.99 |
| Photon file io_uring | 40.10 | 38.76 | 3.55 | 2.32 | 0.31 |

The read throughput of the directory scheme reached 134.6 MiB/s during the short test, but decreased to 38.76 MiB/s afterward. Under continuous load, it saves approximately 69% of CS process CPU usage compared to AIO, with the read P99 decreasing by about 22% and the write P99 increasing by about 21%. Both SPDK configurations use default completion polling. The file layout, kernel execution, and Photon's waiting methods also change simultaneously. The measured CPU difference is attributed to the entire link. It is hoped that reducing CPU usage under the existing image layout can also be achieved by referring to the existing `--spdk-aio-interrupts` configuration. [SPDK Completion Notification Single-Channel Measurement](#server-io)

### Environment, verification and reproduction

- The measured revision was `6a2bde9db060ebd760e8a43ce5200f3bca3bd1e5` on `experiment/chunkfs-io-engines`, based on the development working-tree snapshot `9a03baa`. The Release build used Clang 16.0.6, libc++ 16, SPDK v25.09, Photon `2c70e439` and liburing 2.15. The KVM guest had 32 vCPUs on a Xeon Platinum 8582C and ran Linux 5.15.120. The `/data00` filesystem was ext4 on `/dev/vdb`. Host caching and the underlying medium were unknown. PCIe NVMe passthrough requires a separate measurement. [Revision and binary SHA-256](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-chunk-io-engines/run.json)
- The disk owner is bound to 8 CPU cores and 16–17 auxiliary threads. The SDK runs on CPUs 9–15. The maximum number of active devices is 32. The process has a memory budget of 1 GiB, and the maximum number of derived connections is 18. Each concurrent caller accesses their own Chunk, with a batch size of 1. Each person waits for one acknowledgment at a time. Chunks are specified in capacity and pre-allocated. The load is generated using Chunk IDs and request serial numbers to create verifiable and compressible data. The service retains the actual journal, 60-second checkpoints, and default background tasks. Regular writes are confirmed based on device IO completion, while lifecycle persistence is performed separately. The three engines share the test load during this experiment.
- The main matrix recorded a duration of 23:36:22 to 23:43:20, covering 4 KiB, and another duration of 23:44:41 to 23:48:40. The two sets of official samples consisted of 1,672,704 Append operations and equivalent Read operations, totaling 28.27 GiB in each direction. The actual offset, EOF, unique_id, and all read bytes for each Append operation were checked. After each set of operations, the system was restarted to read back all Chunk data from the last round and verify the Writable or Sealed status of the data. There were also three SIGKILL scenarios followed by read-back tests. The `O_DIRECT` of the actual data FDs was checked, and one ring was observed in each uring process, with zero AIOs. During the official period, there were zero CRC errors, connection failures, and memory rejects in CS services, services, transmissions, and RPC operations. [SDK Driver](../../tests/benchmarks/chunk_io_engine_client.cc) · [Service Logs, Scenario Counts, and Restart Notifications](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-chunk-io-engines/observations.tar.xz)
- The default build passed 50 tests, and the experimental build passed 51 tests. New independent process scenarios were tested using the C API and SDK for operations such as Create, Append, Read, Seal, Trim, and Delete. After that, SIGKILL signals were sent to verify that SPDK AIO writes are reopened by SPDK io_uring, reopened in reverse, and the Photon directory is reopened in place. Final adjustments were made to the directory engine's device error classification and occupancy metrics. Finally, the full matrix and strong read-back operations were rerun using the final binary version. The official tables used independent repeated samples from the aforementioned measurement version.[Regression Logs and Final Binary Re-testing](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-chunk-io-engines/validation.tar.xz)
- The file scheme allocates and recovers files in chunks based on individual orders. Currently, there is no reconciliation of online orphan files, nor is there any physical usage statistics for each storage device. The operations of openat and fstat for cold chunks are synchronized by the owner thread. The latency in metadata processing for large amounts of cold chunks requires separate verification. In this round, no engine-specific acceptance tests for cross-replica repairs or device failure injections were conducted, nor was a system-wide power failure simulation carried out. The production images use SPDK AIO, and both candidates were enabled through experimental construction.[Construction and Configuration](../publish/build.md#experimental-storage-engines)

For replication, prepare a mount point that supports direct IO, an independent empty result path, and a Release build with the experimental engine enabled. The default binding to cores is the same as above, which can be modified in the independent driver.

```sh
python3 tests/benchmarks/run.py chunkserver --mode io-engines --trials 6 \
  --build-dir "$BUILD" --data-dir "$SCRATCH" --output "$OUT/matrix"
python3 tests/benchmarks/chunk_io_engines.py --build "$BUILD" --scratch "$SCRATCH" \
  --output "$OUT/sustained" --workload sustained-4k --rounds 3
python3 tests/benchmarks/chunk_io_engines.py --build "$BUILD" --scratch "$SCRATCH" \
  --output "$OUT/crash" --smoke
```

<a id="file-spdk-aio-uring"></a>

## bd095cf working trees · ChunkServer file, SPDK AIO and io_uring paths

Measured on 2026-11-22.

On this ext4/virtio virtual machine, it is recommended to converge the Chunk data plane to the same spdk blob implementation. When both sides are pre-allocated, the throughput for 64 KiB Append operations per path increases from 9.84 MiB/s to 75.42 MiB/s, while the P99 time reduced from 8.94 ms to 1.32 ms. Both production configurations were submitted using Linux AIO. When Photon io_uring is enabled separately, the P99 time for 8 KiB direct write operations per path is 716 µs, which is the same as that achieved with libaio. [Round-robin throughput](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/matched-trials.csv) · [Independent process latency and Photon results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/summary.json)

### Data path and submission mechanism

| Location | file | spdk-aio |
|---|---|---|
| Storage targets handed over to CS by applications | Directory: Each Chunk instance corresponds to a regular file, with a limit on file descriptor caching | A pre-prepared image file, with each Chunk instance corresponding to one of the spdk blobs |
| SDK and CS’s RPC | loopback TCP, Photon epoll | Same |
| Regular foreground data IO | Each 4 KiB physical page is copied to or from the aligned buffer, and submitted page by page through Photon libaio, waiting for completion | Batch submission of consecutive pages, with a default limit of 64 pages. When the request buffer belongs to the DMA pool, it is directly passed to the spdk blob |
| Kernel submission and completion | Linux AIO's `io_submit` waits for completion through Photon | SPDK AIO bdev's `io_submit` allows disk owners to complete polling in the same thread and execute callbacks. |

The `PHOTON_ENABLE_URING=OFF` is used in production. When the CS starts up, Photon epoll is always selected. `file` initializes Photon libaio, and the SPDK mode automatically initializes bdev. For each actual CS instance, the entire process from startup, creation, 64 appends, 64 reads, to shutdown was tracked separately. `file` performed 269 `io_submit` operations, while `spdk-aio` performed 675 operations. Both had zero `io_uring_setup` and `io_uring_enter`. The counts include SPDK formatting and lifecycle IO. The data IO per request is shown in the table below. The option `--spdk-aio-interrupts` only changes the way waiting is handled. [System call records](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/io-engines.txt) · [CS initialization](../../src/service/chunkserver_host.cc) · [Current file backend](../../src/chunkserver/file_chunk_fs.cc) · [spdk blob submission and completion](../../src/chunkserver/spdk_chunk.cc)

### SDK-to-ChunkServer measurements

2026-11-22, 20:34–20:36 Beijing time: Test two default allocation strategies that meet the repository's unified benchmark. From 20:37–20:38, check independent production processes. From 20:50–20:52, re-test throughput using the same capacity and pre-allocation strategy. The version is `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63`, with the current workspace changes. Release, Clang 16.0.6, libc++ 16, jemalloc, SPDK v25.09, and Photon `2c70e439` are used. Overwrite and fault injection are disabled. The KVM virtual machine has 32 Xeon Platinum 8582C vCPUs, Linux 5.15.120.bsk.3-amd64, and `/data00` is set to ext4. The client device is virtio-blk `/dev/vdb`. No PCIe NVMe is connected this time. [Binary fingerprints and time groups](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/run.json)

The throughput is measured in MiB per second, based on the median value of six rounds of measurements. Each group is pretreated with one additional round before the actual rounds begin. Each sample uses a new target. Both sides use the same `Create(capacity, preallocate=true)`, with a capacity equal to the number of bytes that each Chunk will contain after writing. The Create operation occurs outside the timing interval. QD1 consists of one Chunk, one producer, and one connection. QD8 consists of eight Chunks, eight producers, and eight connections. Each producer sends only one piece of data at a time, with a batch size of 1. The disk owner is bound to CPU core 8, while clients have access to CPUs 9–13. All tests are conducted using CS, and services are invoked via TCP. Data is written before reading it. Each piece of data is verified individually. The lifetime of these tests is determined by the persistent benchmark configuration. Both allocation strategies result in no busy retries or data I/O errors during the actual rounds. [Same pre-allocated results per round](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/matched-trials.csv) · [Default allocated results per round](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/unified-trials.csv)

| User request | file Append | spdk-aio Append | file Read | spdk-aio Read | Data submissions per Append, file / spdk blob |
|---|---:|---:|---:|---:|---:|
| 4 KiB, QD1 | 3.95 | 7.28 | 5.36 | 10.79 | 2.00 / 1 |
| 64 KiB, QD1 | 9.84 | 75.42 | 19.59 | 72.32 | 17.05 / 1 |
| 64 KiB, QD8 | 13.15 | 185.50 | 126.80 | 169.49 | 17.05 / 1 |
| 1 MiB, QD1 | 12.52 | 270.62 | 24.23 | 272.28 | 257.88 / 5 |

The number of data submissions for file is calculated by dividing the actual data IO bytes by 4,096, and libaio is called once per page. SPDK uses the spdk blob data submission count, and a single blob request may still be split at the kernel block level. In 64 KiB single Append operations, both methods write an average of 69,845 B to the data plane. File also copies the same amount of staging data, while SPDK counts this as zero. Page encoding and end-of-page processing also generate their own copies. For 4 KiB single Append operations, the CPU time for the process is approximately 142 µs for file and 432 µs for SPDK, including the embedded server and client. Default active polling consumes CPU resources. The median RSS sizes for independent production CSs after small IO writes are 32.35 and 111.39 MiB, respectively.[Phase count and CPU data](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/summary.json)

Separate processes ran the public `ChunkSdk` and the production `kytestore_chunkserver`. Both configurations used explicit preallocation. The test checked `O_DIRECT` on the actual data write file descriptor. Each configuration ran six times, with 1,024 operations per 4 KiB run and 192 per 64 KiB run. The table reports pooled per-call SDK P50 and P99 in ms. The test verified the reported start and EOF on 14,592 Appends. It also compared all 14,592 read results byte for byte before shutdown and again across 24 orderly restarts. A successful ordinary Append issues no additional per-call fsync. This test covers recovery after an orderly process shutdown. [Per-call latencies and verification logs](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/observations.tar.xz)

| User request, QD1 | file Append | spdk-aio Append | file Read | spdk-aio Read |
|---|---:|---:|---:|---:|
| 4 KiB | 1.002 / 1.967 | 0.525 / 1.094 | 0.862 / 1.863 | 0.356 / 0.879 |
| 64 KiB | 6.106 / 8.939 | 0.669 / 1.317 | 3.056 / 7.056 | 0.626 / 1.411 |

### Photon io_uring experiment

20:42–20:43, enabling io_uring for the same Photon in the independent build, with liburing 2.15 linked. The same executable uses `INIT_EVENT_EPOLL + libaio_pwritev/preadv` and `INIT_EVENT_IOURING + iouring_pwritev/preadv`. The same 64 MiB file is written directly, using an aligned iovec for the same set of offsets. The disk coroutine fixes the CPU to 8, and SQPOLL and IOPOLL are disabled. 8 and 68 KiB are close to the physical byte count commonly seen in requests of 4 and 64 KiB after encoding. After each write, fsync is performed, followed by byte-by-byte verification of reads. This barrier is not within the timing interval. Each verification coroutine resumes on the same native thread. System call tracking is performed in another independent round, and the io_uring group observed 138 `io_uring_enter` calls. This set of data covers Photon and file descriptors, while the SDK, RPC, and spdk blob are outside the timing range. [Photon's io_uring API](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/iouring-wrapper.h) · [Round-by-round Results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/photon-trials.csv)

| Physical I/O | libaio write / read (MiB/s) | io_uring write / read (MiB/s) | Runs with higher io_uring throughput out of six, write / read |
|---|---:|---:|---:|
| 8 KiB, QD1 | 18.18 / 24.05 | 17.67 / 24.55 | 2 / 3 |
| 8 KiB, QD8 | 114.70 / 117.00 | 102.31 / 136.42 | 1 / 5 |
| 68 KiB, QD1 | 126.60 / 146.95 | 124.02 / 159.62 | 3 / 3 |
| 68 KiB, QD8 | 451.26 / 268.30 | 391.46 / 297.77 | 3 / 3 |

The write throughput for 8 KiB per path in P50/P99 scenarios has changed from 420/716 µs to 431/716 µs. The read throughput for 8 KiB per path has improved, while the write throughput has decreased. There is a significant fluctuation in the results for larger IO operations. The results on the virtual machine allow for evaluating benefits by request type. Previous tracking of single-path 4 KiB Append operations showed that most of the time for spdk blob submission to callback occurred within the interval from client block request issuance to completion.[Single-path Latency](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/summary.json) · [Block Request Latency Attribution](#server-io)

### Engine selection and integration criteria

1. It is recommended to retain a set of persistent Chunk data implementation for `PhotonSpdkChunkFS`. Ordinary Linux development machines and virtual machines connect to file images, while bare-metal NVMe deployments connect to PCI addresses and namespaces. Both use spdk blobs, DMA, lifecycle, and recovery mechanisms. When migrating file data, first retain the directory ownership, disk identity, journal, and chunk meta checkpoints required for startup, then migrate tests that rely on ordinary Chunk files. The independent construction of the SDK can be retained. The existing `.chunk` directory and SPDK blobstore images use their respective container layouts. [Startup Code](../../src/service/chunkserver_host.cc) · [SPDK NVMe Driver](https://spdk.io/doc/nvme.html)
2. To use io_uring on images, the appropriate interface is the block device driver provided by SPDK, which is submitted and processed by the existing disk owner. Turning on the io_uring compilation option in Photon only makes the explicit io_uring API available in Photon. PCIe passthrough NVMe is handled asynchronously through the user-space hardware queue. The Photon network engine for RPC can be evaluated independently. [SPDK AIO Implementation](https://github.com/spdk/spdk/blob/v25.09/module/bdev/aio/bdev_aio.c) · [Photon Engine Initialization](../../src/service/chunkserver_host.cc)
3. At 20:48 the production CS object files were relinked with the unmodified SPDK v25.09 uring bdev in place of the AIO attachment. The module advertised Read and Write. FLUSH returned `ENOTSUP`, and CS exited with code 2 before opening its listener, as expected. The upstream uring module also falls back to an ordinary open if `O_DIRECT` fails. Integration requires direct I/O and a working fsync barrier that propagates its result. Then test full queues, short submissions, Seal, repair installation and crash recovery. Compare SDK P99, throughput and CPU per operation on the same spdk blobs before deciding whether to replace AIO. [Startup probe](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/io-engines.txt) · [SPDK uring open logic](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c#L84-L100) · [Supported SPDK uring operations](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c#L648-L663)

### Reproduction

Archive provides SDK-driven, Photon-driven versions with both engines, independent CS tracing, SPDK-mounted probes, and summary scripts. Original packets retain commands, timing, and logs from both preheating and final rounds. Run `python3 summarize.py RAW_DIR OUTPUT_DIR` in the original packet directory structure to regenerate tables from individual data points. The following commands are used to BUILD with Release Ninja in the repository root directory: `BUILD` points to the production BUILD directory, and `OUT` points to the created private directory. For standalone installation of libc++ or libaio, set the corresponding header files and library search paths. [Drivers and reproduction scripts](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/reproduce.tar.gz) · [Raw records](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/observations.tar.xz) · [Compilation conditions](../publish/build.md)

```sh
git show 02ffad2431f4a4ec7e44169ccdf2b915c328748d:tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/reproduce.tar.gz | tar -xz -C "$OUT"
clang++-16 -stdlib=libc++ -std=c++17 -O2 -Iinclude "$OUT/sdk-driver.cc" \
  -L"$BUILD" -Wl,-rpath,"$BUILD" -lkytestore_client -o "$OUT/sdk-driver"
python3 "$OUT/standalone.py" "$BUILD" "$OUT/sdk-driver" "$OUT/standalone"
python3 "$OUT/live-syscalls.py" "$BUILD" "$OUT/sdk-driver" "$OUT/live-probe"
python3 "$OUT/compare.py" "$BUILD" "$OUT/bench"
python3 "$OUT/matched-profile.py" "$BUILD" "$OUT/matched-build"
python3 "$OUT/compare.py" "$OUT/matched-build" "$OUT/matched"
PHOTON_SRC="$PHOTON_SRC" EXPERIMENT="$OUT" bash "$OUT/run-photon.sh"
python3 "$OUT/uring-gate.py" "$BUILD" "$SPDK_ROOT" "$OUT/uring-prefix" "$OUT/uring-gate"
python3 "$OUT/summarize.py" "$OUT" "$OUT/summary"
```

<a id="io-uring-queue-depth"></a>

## bd095cf working trees · io_uring under high concurrency

Measured on 2026-11-22.

2026-11-22, Beijing time 21:16–21:42. The production ChunkServer continues to use SPDK AIO. Based on the SDK peak throughput, both 4 KiB append and read operations are outperformed by AIO. io_uring has been shown to improve latency for shorter workloads, and Photon direct file IO has practical benefits. The throughput for 64 KiB high-concurrency reads is almost the same for both engines.

### SDK to spdk blob

Each SDK call waits synchronously for completion, with each call thread corresponding to a Chunk. The SDK uses TCP, and persistent data is stored in independent AIO images. Both groups use the same Photon epoll, RPC, verification, DMA, spdk blob, and owner for callback operations. The AIO group uses production Linux AIO bdev, while the io_uring group uses experimental bdev only when the device is connected in the benchmark program. Each startup checks the `O_DIRECT` of the actual data FDs. Each cell represents the median throughput over six rounds, measured in MiB/s, with the order being **AIO / io_uring**. The default maximum IO limit for devices in transit is 32. [Data for each round of SDK](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-io-depth/sdk-trials.csv)

| SDK concurrency | 4 KiB Append | 4 KiB Read | 64 KiB Append | 64 KiB Read |
|---:|---:|---:|---:|---:|
| 1 | 6.9 / 6.5 | 9.3 / 9.9 | 74.3 / 82.9 | 77.0 / 115.2 |
| 8 | 37.8 / 35.7 | 47.8 / 46.0 | 182.1 / 182.7 | 169.3 / 169.4 |
| 16 | 71.4 / 63.0 | 80.6 / 81.2 | 187.1 / 191.0 | 169.6 / 169.3 |
| 32 | **106.4 / 82.3** | **102.4 / 88.0** | **200.0 / 205.0** | 169.9 / 169.6 |
| 64 | 92.4 / 75.5 | 89.1 / 83.0 | 197.6 / 203.0 | **170.0 / 170.2** |

With 32 concurrent requests and 4 KiB append operation, the P99 time is 2.11/2.49 ms, and the total CPU usage is 59.7/72.7 µs per request. In this case, AIO has consistently led in write throughput over six rounds, and in read throughput, it led for five out of six rounds. When 64 SDK calls are in transit, the median peak device throughput for 4 KiB append operation is 30/32, and for 64 KiB, it is 32/32. [P50, P99, CPU, and queue peak values at each concurrency point](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-io-depth/summary.csv)

### Longer workloads and deeper device queues

Fixed 64 SDK call threads, increasing the number of requests per stage from 4 KiB per round from 4,096 to 16,384, and increasing the size of 64 KiB from 2,048 to 4,096. The maximum number of requests in transit for devices is set to 32 and 64 respectively. The format remains **AIO / io_uring**. The P99 value in the table is the median of P99 values for each round of SDK requests. The CPU includes SDKs, RPC, and storage threads within the same process.[Data for long load in each round](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-io-depth/sdk-steady-trials.csv)

| Device limit | Request | Throughput (MiB/s) | P99 ms | CPU per operation (µs) |
|---:|---|---:|---:|---:|
| 32 | 4 KiB Append | 95.8 / 87.5 | 9.00 / 4.13 | 66.8 / 70.4 |
| 64 | 4 KiB Append | 95.1 / 87.0 | 7.62 / 4.06 | 66.0 / 71.0 |
| 32 | 4 KiB Read | 39.1 / 40.6 | 12.67 / 12.33 | 134.5 / 130.6 |
| 64 | 4 KiB Read | 39.2 / 40.7 | 7.85 / 7.84 | 134.2 / 130.8 |
| 32 | 64 KiB Append | 182.1 / 185.7 | 35.48 / 36.80 | 398.8 / 389.5 |
| 64 | 64 KiB Append | 182.1 / 184.9 | 41.13 / 40.69 | 397.3 / 391.4 |
| 32 | 64 KiB Read | 169.7 / 169.2 | 35.45 / 36.56 | 451.0 / 453.7 |
| 64 | 64 KiB Read | 169.5 / 169.5 | 40.23 / 39.78 | 441.8 / 448.0 |

After expanding to 64, the throughput of both engines is roughly equal. For the 4 KiB Append operation, the median peak in the in-transit data is 64/32, and for the other three scenarios, it is 64/64. The 4 KiB write P99 for io_uring decreases by approximately 47% under this load, while the throughput drops by about 8.5%. Among the same group of loads, its 4 KiB read throughput is about 4% higher. The total number of requests and the data range per Chunk in the two sets of SDK experiments are different, so the comparison is only made for the same row in the table. The current data is not sufficient to attribute the absolute difference between the two loads to the device or scheduler.

<a id="io-uring-queue-depth--direct-file-io-with-photon"></a>

### Direct file I/O with Photon

Test the submission capability of the same Photon program on ext4 files separately. On CPU 8, coroutines call vectored read/write functions of Photon libaio and io_uring. All operations are verified with thread IDs. The same pre-filled 544 MiB file is used to verify the read-back data. 8 KiB and 68 KiB correspond to the common physical page transfer sizes of 4 KiB and 64 KiB requested by users. The results show **Physical** MiB/s, while the SDK table shows **User** MiB/s. [Direct IO per round of data](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-io-depth/direct-trials.csv)

| Device concurrency | 8 KiB write | 8 KiB read | 68 KiB write | 68 KiB read |
|---:|---:|---:|---:|---:|
| 1 | 18.6 / 19.2 | 25.5 / 24.8 | 121.3 / 122.0 | 144.4 / 141.9 |
| 8 | 112.0 / 106.6 | 111.5 / 124.5 | 182.2 / 183.7 | 179.8 / 179.8 |
| 16 | 189.1 / 195.9 | 79.1 / 220.9 | 181.9 / 183.1 | 180.0 / 179.8 |
| 32 | 188.8 / 322.8 | 79.7 / 188.0 | 181.4 / 184.1 | 179.8 / 179.8 |
| 64 | 191.6 / 358.9 | 79.0 / 181.0 | 181.8 / 183.5 | 179.9 / 179.8 |
| 128 | 191.9 / 359.7 | 79.5 / 181.3 | 181.8 / 183.7 | 179.9 / 179.9 |
| 256 | 194.3 / 276.7 | 79.3 / 180.9 | 183.3 / 187.0 | 179.8 / 180.0 |

The 8 KiB of QD128 writes to io_uring with a speed of 87%, and the read speed is 2.28 times faster. Both groups of SDK comparisons retain the Photon epoll, and data IO is submitted by SPDK. Changing only the Photon event engine does not alter the existing SPDK AIO bdev disk submission path. The PCIe NVMe path directly submits requests to the controller, and true disk performance requires independent measurement.[Production Photon entry](../../src/service/chunkserver_host.cc) · [SPDK block device description](https://spdk.io/doc/bdev.html)

### Environment, limitations and reproduction

- The baseline is based on the local environment with `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` and modifications to the workspace. The release version includes Clang 16.0.6, libc++ 16, jemalloc, Photon `2c70e439dd1c`, SPDK v25.09, and a trial version of liburing 2.15. The host-visible device is KVM's virtio-blk, with Linux 5.15.120, 32 vCPUs, and the disk is mounted as ext4 on `/data00`. The SDK is allocated to CPUs 9–15, while the disk owner is on CPU 8. During testing, other CPUs were used for local compilation. [Beijing time, version, and binary SHA-256](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-io-depth/run.json)
- Each condition is preheated once, followed by six runs. In each run, the order of test cases is shuffled, and which engine is tested first is alternated. The SDK benchmark uses real TCP, spdk blob, and image data, while the lifecycle journal uses an in-memory fixture. Times for operations such as Create, Format, fsync, and exit are not included in the two sets of SDK read/write timers. The six runs yielded a total of 1,514,496 SDK operations. All successful Read operations were compared with the reference data, and each call was verified through an RPC. Busy retries, stage IO errors, and the number of bytes in staging copies were all zero. There were 3,588,096 direct IO operations in the sixth run. The 68 KiB, QD1, and 128 small hangups in the sixth run overlapped briefly, affecting only these low-concurrency samples. Previous single-path comparisons involved separate SDK/CS processes and kernel submission tracking. [This experiment's log and segmented count](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-io-depth/observations.tar.xz) · [Previous independent process measurement](#file-spdk-aio-uring)
- SPDK v25.09 Original Version: Uring bdev lacks the FLUSH required for the production lifecycle. The experimental program links this module separately, forcing direct open, and includes the `IORING_OP_FSYNC` with drain. The queue is updated according to the actual number of submissions. The experimental version is only used for performance comparison. The semantics of device errors and recovery still require independent verification.[Upstream module](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c) · [Experimental-driven, patch, and summary scripts](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-io-depth/reproduce.tar.gz)
- AIO build passed 50 regression tests, fault injection build passed 53 tests, and standalone build without SPDK passed 36 tests. 24 random downtime and damage checks, as well as 20 replica repair observations, all passed. PCIe paths have been verified and configured, disks have been pre-checked and driver links have been established. Actual IO performance will be subject to acceptance by the target host.[Acceptance records](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-io-depth/validation.json)
- When performing complex statistics, simply point the `summarize-depth.py` file in the reproduction package to the current raw data directory. Photon records each timing separately by round, size, concurrency, engine, and operation. Each file is organized in little-endian 32-bit nanoseconds, sorted by request sequence.[Sequential direct IO latency](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-io-depth/direct-latencies.tar.xz)

Re-testing requires enabling the Release build of SPDK, setting up a separate Photon build with io_uring, and having liburing 2.15 installed in the directory. Both SDK benchmarks use the same Client shared library. The following command runs in the unzipped test package directory, where `SCRATCH` points to the temporary directory already existing on the target data disk. The subsequent code only modifies the path resolution when attaching the AIO image, ensuring that the acceptance build opens the same inode with locked file descriptors.

```sh
mkdir -p "$OUT"
clang++-16 -std=c++17 -O2 -stdlib=libc++ -I"$PHOTON_RING/include" photon-depth.cc \
  "$PHOTON_RING/output/libphoton.a" -L"$URING_PREFIX/lib" -Wl,-rpath,"$URING_PREFIX/lib" -luring \
  -L"$LIBAIO_PREFIX/lib" -Wl,-rpath,"$LIBAIO_PREFIX/lib" -laio -lssl -lcrypto -lz -ldl -pthread -o photon-depth
python3 sweep.py ./photon-depth "$OUT/direct" --data-dir "$SCRATCH"
python3 link-bench.py "$BUILD" "$SPDK_ROOT" "$URING_PREFIX" "$OUT/uring"
python3 rpc-depth.py "$BUILD/chunkserver_bench" "$OUT/uring/chunkserver_bench" "$OUT/sdk" --data-dir "$SCRATCH"
python3 rpc-depth.py --saturation "$BUILD/chunkserver_bench" "$OUT/uring/chunkserver_bench" "$OUT/steady" --data-dir "$SCRATCH"
```

<a id="io-uring-submit-timing"></a>

## bd095cf working trees · Effect of io_uring submission timing on ChunkServer

Measured on 2026-11-22.

2026-11-22 22:55–22:56 (Beijing time), testing three image implementations for the same SDK → TCP → ChunkFS → spdk blob link. SPDK AIO calls Linux `io_submit` when processing requests. In SPDK v25.09, the uring bdev prepares the submission queue entries (SQE) before the next bdev poll calls `io_uring_submit`. The experimental version attempts to submit immediately after preparing each read/write SQE, continuing with the original completion polling, CPU binding, and storage semantics. [SPDK AIO source code](https://github.com/spdk/spdk/blob/v25.09/module/bdev/aio/bdev_aio.c) · [SPDK uring source code](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c)

### Comparison on the same SDK path

32 SDK threads, 32 connections, accessing 32 Chunks respectively. The maximum number of Chunks that the device can process simultaneously is 32. The numbers in the table represent the median of six formal rounds. The running order is adjusted in each round, with each of the three engines and the six possible arrangements being used once. The throughput is calculated in user bytes. The CPU includes both the SDK and the server. The backend time is measured from the submission of ChunkFS to the receipt of the SPDK callback, with the average value taken from the sampled requests in each round. [Round-by-round Results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-uring-submit/trials.csv)

| Engine and submission timing | 4 KiB Append MiB/s | 4 KiB Read MiB/s | 64 KiB Append MiB/s | 64 KiB Read MiB/s | Backend time per 4 KiB Append (µs) | Process CPU per 4 KiB Append (µs) |
|---|---:|---:|---:|---:|---:|---:|
| SPDK AIO, submits immediately upon request | 98.2 | 97.7 | 204.7 | 169.9 | 404.2 | 63.2 |
| SPDK io_uring, submits at the next polling time | 83.3 | 87.8 | 207.0 | 170.1 | 527.2 | 72.3 |
| SPDK io_uring, attempts to commit as soon as a request is received | 97.3 | 98.5 | 214.1 | 170.1 | 415.2 | 64.4 |

Two implementations achieved 4 KiB read and write operations with immediate submission leading in all six rounds. The SDK P99 for 4 KiB Append reduced from 2.49 ms to 2.12 ms, while AIO achieved 2.11 ms. This indicates that the timing of submission can explain most of the throughput differences at this concurrency point. The production version still uses SPDK AIO. Performance at deeper queues, high loads, and with real PCIe NVMe requires measurement on each path.[Previous concurrency curve](#io-uring-queue-depth)

### Waiting before submission

Another separate diagnostic binary is used to fill in the SQE during the original uring bdev process, and the SPDK clock is read when `io_uring_submit` is called. The actual number of 8 KiB requests transmitted is counted, and the number of submissions in this round is measured. Each item in the table is the median of the average values over six rounds. Neither of the two uring binaries used for throughput comparison includes this measurement point.[Timing before committing](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-uring-submit/before-submit.csv)

| 8 KiB physical I/O | Hits per run | Mean operations per batch | SQE ready to submission attempt (µs) | Submission call itself (µs) |
|---|---:|---:|---:|---:|
| Writing | 4,096 | 15.5 | 53.9 | 24.5 |
| Read | 4,064 | 15.3 | 19.4 | 24.0 |

4,096 entries, each with a size of 4 KiB, result in a total user data size of 16 MiB. All three configurations write 32 MiB to the spdk blob, with each entry having a single data submission. The last read of each chunk can reuse the tail page. The remaining 32 entries each generate 4 KiB of physical IO. The time taken for each submission in the table is calculated based on the entire batch of requests that originated that call. Early submissions can also affect the rate at which the device receives requests. Therefore, 53.9 µs cannot be used to evenly distribute the total backend time difference between the two strategies.

### Conditions and reproduction

- Local `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` has made changes to the workspace. Clang 16.0.6, libc++ 16, Release, Photon `2c70e439dd1c`, SPDK v25.09, liburing 2.15. The KVM target's `/data00` is an ext4 file system for virtio-blk. The disk is located on CPU 8, and the SDK is on CPUs 9–15. No PCIe NVMe devices were used in this operation. [Version, binary fingerprint, and runtime](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-uring-submit/run.json)
- Each group is preheated first, and in total six rounds of testing cover 184,320 SDK requests. Each read operation compares user data, and each request involves an RPC call and a spdk blob data submission. All three engines verify `O_DIRECT`, with no IO errors, Busy retries, or staging copies. The lifecycle journal within the benchmark is a memory-based fixture, and timing only covers standard Append and Read operations. [Logs and segment counts for each round](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-uring-submit/logs.tar.xz)
- Two uring binary versions are linked separately to the previously used comparison experiment bdev. These versions include real fsync, forced direct open, and partial commit count processing. The immediate commit version only attempts to commit after the read/write SQE is enqueued. The remaining entries are still processed through polling. The scope of this comparison includes normal read/write performance.[Reproduction script and patches](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-uring-submit/reproduce.tar.gz)

In the directory where the decompiled package is located, use the Ninja Release build with SPDK enabled to run the build. Set the `SCRATCH` as the temporary directory for the target storage mount point, and `OUT` as the new result directory.

```sh
mkdir -p "$OUT"
python3 variants.py "$BUILD" "$SPDK_ROOT" "$URING_PREFIX" "$PWD/support" "$OUT"
python3 compare.py "$OUT/results" "$BUILD/chunkserver_bench" "$OUT/poll/binary/chunkserver_bench" "$OUT/at_enqueue/binary/chunkserver_bench" --scratch "$SCRATCH"
python3 queue-timing.py "$BUILD" "$SPDK_ROOT" "$URING_PREFIX" "$PWD/support" "$OUT"
python3 observe.py "$OUT/timing/binary/chunkserver_bench" "$OUT/timing-results" --scratch "$SCRATCH"
```

<a id="server-io"></a>

## bd095cf working tree · Server-side I/O latency for single-flight 4 KiB Append

Measured on 2026-11-22.

During default polling, the time taken for the submission from spdk blob to the callback accounts for **94.8%** of the total time. Among the 9,216 requests, 9,209 did not involve any exit of the Linux thread from the disk owner during the client block request issuance process. The backend P50 for these requests still took 356.9 µs. The server-side submission, device waiting, completion, and request coroutine recovery can be verified individually. [Individual results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-server-io/policy-io.csv.gz) · [Quantiles and scheduling statistics](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-server-io/policy-summary.json)

### Measurement conditions

- 2026-11-22, 18:19:52–18:21:17 Beijing time. Comparing the results of polling and completion notifications. From 18:23:39 to 18:25:00, comparing the positions associated with each “owner”. Each group of experiments consists of six rounds of rotation. Each condition involves 1,536 records per round. A preliminary check was conducted on the data collection process. There were a total of 110,592 append operations in both groups of experiments. For each record, the offset and EOF values were checked. Each instance was read byte by byte after writing and restarting. All 72 restarts passed the verification. [Versions, binary SHA-256, and round-time](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-server-io/run.json)
- Local `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` has made changes to the workspace. Release, Clang 16.0.6 + libc++ 16, jemalloc, SPDK v25.09, Photon submitted `2c70e439`, wire v15. Fault injection and coverage were disabled. The independent SDK communicates with the production ChunkServer via loopback TCP. A single pre-allocated Writable Chunk, single connection, single producer, QD1, batch size 1. The host maintains tasks to start as configured, with a checkpoint interval of 60 seconds and a metrics interval of 30 seconds. Each round starts with a new Chunk, and Create, data construction, and verification occur outside the Append timing interval.
- It's a KVM virtual machine, with 32 vCPUs. The processor used is Xeon Platinum 8582C, and the operating system is Linux 5.15.120. The private image has a size of 128 MiB. The image is stored in `/data00`. The file system used is ext4. The device used is virtio-blk `/dev/vdb`. The PCI ID of this device is `1af4:1042`. Every time the machine starts up, the write descriptor for the image is checked and activated with `O_DIRECT`. There is no separate fsync operation when performing normal append operations. The client machine does not have access to NVMe-related features. It's not possible to determine the media type and persistence time of the host machine based on this measurement.

### How the server submits I/O

The request coroutine enters ChunkFS and calls `spdk_blob_io_write` on the disk owner. The Linux AIO bdev constructs a `pwritev` and submits it via Linux `io_submit`. While waiting for a semaphore, the Photon poller coroutine on the same native thread calls `spdk_thread_poll`. After the Linux AIO's completion event yields results, SPDK calls back to ChunkFS layer by layer, and then wakes up the request coroutine. The default strategy involves polling when there is unfinished I/O, and using the sleep interval only when idle. After setting `--spdk-aio-interrupts`, the owner can wait for the SPDK completion descriptor. [Server submission and polling](../../src/chunkserver/spdk_chunk.cc) · [SPDK AIO bdev](https://github.com/spdk/spdk/blob/v25.09/module/bdev/aio/bdev_aio.c) · [AIO patch for this project](../../cmake/spdk-v25.09-aio.patch)

Photon comes with two optional encapsulation methods. bdev encapsulates the SPDK app on independent native threads and submits requests via messages. NVMe encapsulates the polling of NVMe qpair within Photon coroutines. The current version of Photon disables `PHOTON_ENABLE_SPDK`, allowing ChunkFS to directly drive its own SPDK thread and blobstore. RTC is handled by the same disk owner at all three stages: submission, callback, and recovery in user mode. [Implementation of Photon bdev](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/spdkbdev-wrapper.cpp) · [Implementation of Photon NVMe](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/spdknvme-wrapper.cpp) · [SPDK thread model](https://spdk.io/doc/concurrency.html)

### Latency breakdown with default polling

The owner was pinned to CPU 8 and the independent client to CPUs 9–11. The table uses µs. The first three rows use consecutive monotonic timestamps from the same request, so their means can be added. Each column’s percentiles were calculated independently.

| Phase | Mean | P50 | P95 | P99 |
|---|---:|---:|---:|---:|
| spdk blob submission → Client block request issuance | 2.96 | 2.83 | 3.70 | 4.65 |
| Client block request issuance → Completed | 321.30 | 333.93 | 466.61 | 571.87 |
| Guest block request completes → ChunkFS receives the SPDK callback | 14.59 | 12.51 | 24.19 | 35.24 |
| **spdk blob submission → callback** | **338.86** | **356.96** | **492.05** | **608.89** |
| Callback → Request coroutine resumes, single line | 0.96 | 1 | 1 | 2 |

During the submission phase, the P50 time before entering `io_submit` is 0.64 µs, and the time from system call entry to block request issuance is 2.17 µs. The total time of 12.51 µs includes processing by Linux, visibility of AIO completion, retrieval of completion by owner, and SPDK callback. The independent times of each step within this boundary have not been measured. The block device phase includes the virtio queue, virtualization backend, and notification of completion back to the client. There are no observation points within the host machine.

Taking the second round with `trace_id=7000569`, the actual value is **3.191 + 330.256 + 23.517 = 356.964 µs**. Both the Linux submission thread and the ChunkFS callback thread have the TID 955908, and this thread was not interrupted during the entire interval. The CPU 14 received the block completion notification, and the CPU 8 executed the SPDK callback. Observing the maximum value across the entire window may mask the cause of the issue. In the default polling group, there is a block request that takes 230 µs to complete, and the callback is executed approximately 4.90 ms after the block is completed. No record shows that the owner was interrupted by Linux during this period. The client data is insufficient to determine the specific cause of this anomaly.[Individual observations](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-server-io/policy-io.csv.gz)

Each user request carried 4,096 B, and the layout provided 4,082 B of payload per page. With default polling, each of 9,216 requests issued one spdk blob data submission. Of those, 9,186 wrote 8 KiB and 30 wrote 12 KiB. Linux issued one block request in 9,180 cases and two in 36. For two requests, the table measures wall time from the first dispatch to the last completion. Restricting the sample to a single block request still placed 94.8% of the time at the block device. [Physical requests and bytes by run](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-server-io/policy-trials.json)

### Completion notification and CPU affinity

| P50 / P99 (µs), 9,216 operations per configuration | Default polling | Completion notification |
|---|---:|---:|
| Only server-side trace, spdk blob submission → Callback received | 256.66 / 561.69 | 425.97 / 775.21 |
| Record kernel events simultaneously, spdk blob submission → Callback received | 356.96 / 608.89 | 433.36 / 781.88 |
| Record kernel events simultaneously, block completion → Callback received | 12.51 / 35.24 | 32.93 / 328.32 |
| Time when the owner is not on the CPU after the block is completed. | 0 / 0 | 29.91 / 311.06 |
| Requests where the owner exits during submission to the callback. | 7 / 9,216 blocks. | 9,216 / 9,216 blocks. |

Completion notifications allow the owner to sleep during IO waiting periods, overlapping with the device's working time. After only checking block completion, the notification mode still shows a significant wake-up latency. The default polling results show that the block device time accounted for in six collections is 91.8%–95.9%. There is a clear time difference between the operation of collecting kernel events and the operation of only generating server-side traces. The latter should be used to estimate regular backend latency, while the same kernel events can be used to determine processing times. When all individual trace calls are disabled, the P50/P99 values for the polling group are 479.26/953.99 µs.[Results of polling and completion notifications.](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-server-io/policy-summary.json)

In the second set of experiments, the same virtio queue was used, with CPU 8 and CPU 14 taking on the role of owners in sequence. The IRQ 64 of this queue was handled by CPU 14. The clients in both positions used the same CPU, while the collector was bound to CPU 20. The collected logs were written to tmpfs, and the AIO image remained on the `/data00` disk.

| Default polling, P50 / P99 (µs) | owner CPU 8 | owner CPU 14 |
|---|---:|---:|
| Block completion → callback, kernel event collection. | 22.62 / 33.00 | 3.70 / 13.88 |
| spdk blob submission → callback, only server-side trace. | 385.52 / 611.69 | 234.62 / 426.96 |
| Normal SDK call round-trip, disabling individual trace and kernel collection. | 530.12 / 993.14 | 706.46 / 1,185.82 |

In all six runs, pinning the owner to CPU 14 reduced backend P50 and P99 but increased ordinary request round-trip P50 and P99. In traced requests without kernel event collection, the median per-request time outside the server trace increased from 217.69 µs to 382.62 µs. Its component costs remain unmeasured. Requests on CPU 14 also used kernel workers. Across the full I/O interval the median time the owner spent off CPU was only 1.33 µs. Keep default polling for low-latency workloads and leave owner affinity configurable. When choosing placement, measure both application round trips and storage callback latency. Physical NVMe requires a separate passthrough measurement. [Affinity summary](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-server-io/affinity-summary.json) · [Per-request affinity results](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-server-io/affinity-io.csv.gz)

### Reproduction and verification

The archive includes SDK driver source files, running scripts, server traces at the same clock, block events filtered by physical sectors of test images, and owner scheduling events. Each collection condition is recorded by serial number, start and end time, native TID, sectors sent and completed, and actual byte count. The analyzer checks the sum of each segment, including all officially collected samples. The application endpoint and perf use the same `CLOCK_MONOTONIC`. The Linux kernel's scheduling records only cover client scheduling. [Running scripts and analyzers.](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-server-io/reproduce.tar.gz) · [Original observations.](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-22-server-io/observations.tar.xz)

When running from the root directory of the warehouse, `BUILD` points to the Release directory containing the production ChunkServer and Client, while `OUT` points to an empty directory that has been created. The machine must have the necessary CPU resources, access to perf tracepoints, and a local file system that supports FIEMAP.

```sh
git show 02ffad2431f4a4ec7e44169ccdf2b915c328748d:tests/benchmarks/results/2026-11-22-server-io/reproduce.tar.gz | tar -xz -C "$OUT"
clang++-16 -stdlib=libc++ -std=c++17 -O2 -Iinclude "$OUT/standalone-client.cc" \
  -L"$BUILD" -Wl,-rpath,"$BUILD" -lkytestore_client -o "$OUT/driver"
python3 "$OUT/collect.py" "$BUILD" "$OUT/driver" "$OUT/policy" --period 1
python3 "$OUT/analyze.py" "$OUT/policy" "$OUT/policy-analysis"
# Choose a fresh directory on tmpfs for the affinity experiment.
python3 "$OUT/collect.py" "$BUILD" "$OUT/driver" "$TMPFS_OUT/affinity" --period 1 --affinity
python3 "$OUT/analyze.py" "$TMPFS_OUT/affinity" "$OUT/affinity-analysis"
```

<a id="device-fio"></a>

## fio 3.33, guest device baseline · Direct I/O size and queue-depth sweep

Measured on 2026-11-19.

At 14:18:23 Beijing time, preparations were completed. The three rounds of tests were carried out at 14:24:07, 14:29:51, and 14:35:34 respectively. The tool used was **fio 3.33**. The Linux version was `5.15.120.bsk.3-amd64`. The CPU count was 20. The storage system used was `/data00` ext4, with a guest virtio block device `/dev/vdb`. Direct access was granted to a 2 GiB private file that was already written and synchronized. There were 65 scenarios per round, with a warm-up period of 1 second and testing duration of 4 seconds. In total, 195 jobs were conducted, all of which were successful. The job files and timestamps from the three rounds of tests can be found in the [Raw fio archive](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-19-local-fio/fio-raw.tar.gz).

The following table shows the median of the total latency percentile for each round of fio tests with the combination of libaio + O_DIRECT, single job, and QD1 sequential writing. The complete report also includes results for random reading/writing, QD32, O_DSYNC, and sequential fdatasync.

| I/O size | Write P50 (µs) | Write P99 (µs) |
|---|---:|---:|
| 4 KiB | 378.9 | 741.4 |
| 64 KiB | 610.3 | 946.2 |
| 1 MiB | 5,537.8 | 5,865.5 |

When comparing with ChunkServer, the mirror position, physical byte count, actual queue depth, and synchronization method should be aligned. A single user Append operation may write to multiple physical pages. This set of data provides a reference for the latency of the measured guest storage stack. [Full report](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-19-local-fio/README.md) · [Environment and parameters](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-19-local-fio/manifest.json) · [195 per-run measurements](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-19-local-fio/trials.csv)

<a id="aio-submit-investigation"></a>

## Standalone AIO probe, source revision unrecorded · Native AIO submission latency investigation (2026-11-16)

Measured on 2026-11-16.

Archived on 2026-11-16. Tested builds, media and raw measurements are identified in the [build record](chunkserver-io.md#localkv-and-file-provenance)

### Result

On this cloud **overlayfs** mount (`statfs` magic `0x794c7630`, 4096-byte filesystem
block size), extending a file through 4KiB O_DIRECT native-AIO writes puts much
more time inside the `io_submit` call than preallocated/initialized extent writes.
The owner cannot schedule another Photon coroutine while that call has not
returned, even though all requests retain the same owner TID.

Low-instrumentation run, three rounds with cyclic ordering, **4096 writes per
mode per round**, QD=1:

| Mode | `io_submit` p50 µs, rounds 1/2/3 | p99 µs, rounds 1/2/3 | maximum µs across rounds | Submit-return→CQ observed p50 µs, rounds 1/2/3 |
|---|---|---|---:|---|
| New-file extension | 78.097 / 74.764 / 104.283 | 595.014 / 445.088 / 545.773 | 6118.800 | 1.111 / 1.094 / 1.103 |
| Preallocated, first write | 14.369 / 14.003 / 14.055 | 162.539 / 97.743 / 76.265 | 2974.312 | 63.014 / 55.409 / 97.419 |
| Initialized extent overwrite | 13.339 / 13.340 / 13.357 | 96.065 / 101.880 / 91.766 | 2034.590 | 57.788 / 54.835 / 58.801 |

These are **instrumented call wall times**, including possible OS preemption, not
kernel CPU execution times. CQ observation is when user space actually reaps the
completion, not the device's completion timestamp. Low post-submit CQ wait for
extension is not evidence of faster disks: much of the latency already occurred
inside submission. Quantiles from different stages cannot be added to obtain the
end-to-end quantile.

#### Follow-up OS scheduling evidence

A separate run enabled `getrusage(RUSAGE_THREAD)` immediately around each submit.
The timestamps still enclose only the real `io_submit` call, while usage counters
have a slightly wider interval. Of 4096 submissions per mode per round:

| Mode | Calls with voluntary OS switch, rounds 1/2/3 |
|---|---|
| Extension | 4093 / 4064 / 4085 |
| Preallocated first write | 0 / 0 / 0 |
| Initialized overwrite | 0 / 0 / 0 |

There is no Photon yield in that measured submit wrapper. Together with the call
wall times, this strongly localizes synchronous waiting to the extension submit
path on this filesystem. It does not identify the exact kernel lock/filesystem
operation, nor prove all other submissions are nonblocking. Involuntary scheduling
also occurs and is reported separately in the raw logs.

### Method and overhead

`kyte_aio_submit_probe` is a standalone diagnostic executable with test-only GNU
linker wrappers for actual `io_submit` and `io_getevents`. It bypasses RPC, LocalKV,
CRC and the Chunk format to isolate native-AIO file behavior. All samples are
same-owner, one in-flight IO, 4KiB aligned buffers and offsets. It verifies IOCB,
request fiber and completion pairing.

- Extension: a newly created file, sequential writes beyond current EOF.
- Preallocated first write: `posix_fallocate` reserves the complete size before
  measurement; unwritten extents may still need conversion on first write.
- Initialized overwrite: preallocate, write every block and `fdatasync` during
  **setup only**, then overwrite existing blocks during measurement.
- Each mode uses its own new O_EXCL file. Every mode writes 16MiB per round;
  initialized-mode setup adds extra writes. The three modes rotate order over
  three rounds, not a claim of complete elimination of storage/cache interference.
- No measured write performs a data sync. This is IO-completion latency, not
  durable-write latency. No sync or preallocation was added to the production
  request path.
- Back-to-back `CLOCK_MONOTONIC_RAW` timing baseline: p50 0.018µs, p99 0.020µs,
  max 65.893µs. The maximum demonstrates scheduler noise. The full instrumentation
  also includes wrapper bookkeeping and an extra CQ/return timestamp; no overhead
  subtraction was applied. The optional usage-counter run adds two getrusage
  calls per IO and must not be merged with the lower-overhead performance run.
- `strace` is denied by ptrace policy; perf was unavailable. No kernel stack
  attribution or NOWAIT proof was obtained. This is an overlayfs cloud finding,
  not a physical NVMe benchmark or a universal ext4/XFS conclusion.

Raw observations:

- [Timing CSV](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/aio-submit-20261116.csv)
- [Timing metadata/counters](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/aio-submit-20261116.log)
- [Usage-counter timing CSV](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/aio-submit-rusage-20261116.csv)
- [Per-submit scheduling counters](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/aio-submit-rusage-20261116.log)

Reproduce on an existing empty test directory with adequate space:

```sh
cmake --build BUILD_DIR --target kyte_aio_submit_probe
BUILD_DIR/kyte_aio_submit_probe EMPTY_DIRECTORY 4096 > timing.csv 2> timing.log
# Use a DIFFERENT empty directory for the usage-counter run.
KYTE_PROBE_RUSAGE=1 BUILD_DIR/kyte_aio_submit_probe OTHER_EMPTY_DIRECTORY 4096 \
  > usage.csv 2> usage.log
```

The executable retains its explicitly named test files for inspection; it does
not delete arbitrary directory contents. Ensure no other benchmarks/builds are
running. It is intentionally not a default CTest throughput test.

### Design implications

Preallocating extents is a promising way to reduce foreground **extension** submit
stalls while retaining same-owner execution. It is not yet enabled in ChunkFS:
preallocation changes how physical EOF relates to the written prefix, and our
current recovery scan treats zero/unwritten pages as corruption. Introducing it
requires explicit written-boundary/recovery semantics, capacity accounting, and
validation on the intended filesystem. Do not quietly change the current layout
or classify preallocated zeros as committed data.

This result does not justify transferring requests to an OS thread pool: that
would violate the desired owner execution model. Better next experiments are
background extent preparation with a clear lifecycle, contiguous-page batching,
and real-server filesystem/native-device tests. Tail overwrite remains a separate
read-consistency problem, not solved by preallocation. io_uring alone also does not
constitute a NOWAIT or nonblocking guarantee.

<a id="photon-owner-audit"></a>

## Instrumented Photon build, source revision unrecorded · Photon request ownership audit

Measured on 2026-11-16.

### Purpose and scope

RTC means the server's request processing, local IO submission, completion reaping,
and resumed request stay on one OS owner thread. It does **not** mean zero OS
scheduling switches or zero cooperative Photon coroutine switches.

`kyte_photon_owner_audit` is a correctness-only diagnostic executable. It runs the
real TCP/native-AIO chain tests, including same-Chunk concurrent append conflicts,
CRC failure, truncated IO, connection lifecycle and timeout cases. GNU linker
wrappers intercept `io_submit`, `io_getevents`, `libaio_pread`, and `libaio_pwrite`.
They are never linked into production or benchmark executables.

For every accepted IOCB submission, the audit records owner TID, submitting Photon
fiber and user-data pointer. Every actual `io_getevents` completion must match a
pending IOCB on the same TID and preserve the request-fiber user data. Each
`libaio_pread/pwrite` return must execute on the original fiber and owner. Pending
IO must be empty at the end and submit/reap/return counts must match. The ordinary
chain's disk and RPC trace also checks TID; in this workload neither 4096-event
trace cap is reached.

This closes the gap between application pre/post-IO tracing and actual CQ
reaping. It validates this tested path and Photon build, not every future path,
configuration, or conceivable failure. In particular, SPDK and io_uring are not
covered. The kernel's own disk worker execution is outside the user-space RTC
contract.

### Observed run, 2026-11-16

Independent Release build, cloud environment, existing pinned Photon/libaio:

| Counter | Observation |
|---|---:|
| Owner TID | 10 (process-local value, changes between runs) |
| Accepted IO submissions | 378 |
| CQ completions | 378 |
| Returns on original request fiber | 378 |
| CQ completions on a distinct Photon polling fiber | 378 |
| Disk trace events | 756 |
| RPC trace events | 663 |
| Photon coroutine switches | 3151 |
| Owner OS voluntary scheduling switches | 24 |
| Owner OS involuntary scheduling switches | 2 |

All submissions, actual CQ reaping and request resumes remained on the owner TID.
CQ is processed by another **coroutine**, not another OS thread. OS switch counts
come from `getrusage(RUSAGE_THREAD)` and coroutine counts from Photon vCPU
`switch_count`. These are diagnostic workload totals, not per-request overhead or
performance results; instrumentation itself changes timing.

The independently built full Release CTest suite passed **9/9**, including this
new audit. Earlier core LocalKV checks also passed C++20 strict warnings and UBSan.
Re-run after changing IO wrappers, threading, scheduling, or request lifetime:

```sh
cmake --build BUILD_DIR --target kyte_photon_owner_audit
ctest --test-dir BUILD_DIR -R photon_owner_audit -V
ctest --test-dir BUILD_DIR --output-on-failure
```

The diagnostic target requires the matching `libaio.h`; CMake searches the system
and the `../include` directory relative to configured `LIBAIO_LIBRARY`.

### Tool limitations

`strace` exists but the cloud denies ptrace (`PTRACE_TRACEME: Operation not
permitted`). `perf` is not installed; `perf_event_paranoid` is 2. No kernel tracing
or cycle attribution was obtained. Do not claim these results prove zero blocking
inside native AIO's submission or filesystem paths.

### Candidate bottlenecks, not yet measured attribution

At the time of this audit:

- CRC32C is bit-at-a-time software on the owner. Hardware-assisted CRC with
  runtime capability detection and identical test vectors is a high-priority
  controlled comparison.
- Multi-page operations submit and await one page at a time. A 4096-byte logical
  IO usually spans two physical pages under the 4090-byte payload layout.
  Contiguous-page batching could reduce submissions and cooperative wakeups;
  preserve the layout and CRC semantics.
- The active per-Chunk lock table allocates and destroys a shared mutex and hash
  node for isolated requests. Stable per-record locks or a bounded reuse strategy
  could avoid that allocator work, with explicit lifetime handling.
- Photon mutex defaults to cooperative yield retries before queueing. A measured
  comparison with zero retries is useful for hot-Chunk contention; this is not
  OS mutex blocking or cross-thread migration.
- Checkpoint batch handoff wakes an OS worker and owner polls at 1ms. This is
  background coordination, not foreground request migration. A bounded pipelined
  queue could reduce artificial per-batch waits; measure disk contention and p99.
- Startup scan, create/open, and some filesystem metadata operations are
  synchronous. Existing-Chunk data IO has no per-append fsync or metadata sync,
  but Linux native AIO does not guarantee `io_submit` can never block internally.
- Directory expansion, memory allocations, checksum work, and large loops consume
  owner CPU even without blocking. Event-loop lag is a useful next metric.

Benchmark these one at a time with the same workload and without simultaneous
builds/tests. Re-run the ownership audit after each change. None of the candidate
items above is an experimentally established dominant bottleneck yet.

### Follow-up: CRC dispatch review

After replacing bit-at-a-time CRC with a constexpr byte table plus runtime-gated
x86 SSE4.2, the independent Release suite passed **11/11**, including the actual
CQ owner audit. Both the normal-dispatch and forced-portable CRC tests now start
with eight OS threads synchronized at a barrier before the first CRC/feature call.
They verify concurrent first-use initialization, known vectors, arbitrary finalized
seeds, streaming extension, unaligned inputs, and comparison against the original
bitwise reference.

SSE4.2 is confined to a function target attribute, not a global compiler ISA flag.
The dispatcher checks CPU support before calling it; other architectures and
unsupported compilers use the portable table. `memcpy` loads avoid alignment and
aliasing violations. The checkpoint rolling-CRC adapter preserves the original
unfinalized internal state by complementing at the Extend API boundary. C++ local
static initialization serializes first selection without a per-call OS mutex.
Actual non-x86 execution has not been tested; forced-portable testing is not an ARM
build. The performance effect is reported separately by the controlled benchmark.

### Follow-up: concurrent readers during append

The independent Release suite passed **12/12** after read-side snapshots were
introduced, including the actual CQ audit. Server reads no longer acquire the
per-Chunk writer mutex; creates/appends remain serialized by that mutex.

The concurrency review checked these owner-thread invariants:

- A read captures published length and, if its range touches the mutable tail,
  copies that tail before yielding on any historical full-page IO.
- Before physical tail overwrite, a writer retains the old published page in
  `pending_tails_`. New readers use it without waiting for the writer. Outstanding
  tail disk reads must drain before the writer overwrites that page; only the
  writer waits. Readers arriving while the writer loads its old tail can perform
  their own tail reads rather than acquire a writer lock.
- Until all append IO completes, reads remain bounded by the old published
  length. Publication of new length, tail-cache update and pending-tail removal
  contain no cooperative yield, so readers cannot mix old length with new tail.
- On a failed read/write, fencing takes the latest directory state instead of
  regressing to a reader's old length. In-flight reads check fencing after IO and
  before success; in-flight writes cannot publish success after another read has
  fenced the Chunk. A read already logically completed before a later fence is
  not retroactively revoked, including while its network response is being sent.
- Tail-cache and LRU references do not survive IO yield. Readers hold local Page
  copies; active tail reads and pending writer-tail entries use scope guards.
  Writer mutex handles remain owned across yields and are reclaimed only after
  the final operation releases them.

Deterministic gated-IO tests cover a writer paused after replacing the disk tail,
pre-existing tail readers, reader progress while a writer loads its tail, copying
tail before a full-page read yield, read-error fencing during a write, a failed
write invalidating a pending reader, preserving new length when an older reader
fails, and 16 concurrent same-Chunk RPC readers. Multi-page append and empty/full
tail cases also remain covered by the local and real-file chain tests.

These are correctness and interleaving tests, not a latency guarantee. Blocking
inside filesystem calls can still prevent the owner from scheduling anyone; see
[submission latency investigation](#aio-submit-investigation). They do not test
all allocation failures or provide durable ACK/automatic reconciliation semantics.
