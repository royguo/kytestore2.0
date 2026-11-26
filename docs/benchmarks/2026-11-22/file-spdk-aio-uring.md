# ChunkServer file, SPDK AIO and io_uring paths

On this ext4/virtio virtual machine, it is recommended to converge the Chunk data plane to the same spdk blob implementation. When both sides are pre-allocated, the throughput for 64 KiB Append operations per path increases from 9.84 MiB/s to 75.42 MiB/s, while the P99 time reduced from 8.94 ms to 1.32 ms. Both production configurations were submitted using Linux AIO. When Photon io_uring is enabled separately, the P99 time for 8 KiB direct write operations per path is 716 µs, which is the same as that achieved with libaio. [Round-robin throughput](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/matched-trials.csv) · [Independent process latency and Photon results](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/summary.json)

## Data path and submission mechanism

| Location | file | spdk-aio |
|---|---|---|
| Storage targets handed over to CS by applications | Directory: Each Chunk instance corresponds to a regular file, with a limit on file descriptor caching | A pre-prepared image file, with each Chunk instance corresponding to one of the spdk blobs |
| SDK and CS’s RPC | loopback TCP, Photon epoll | Same |
| Regular foreground data IO | Each 4 KiB physical page is copied to or from the aligned buffer, and submitted page by page through Photon libaio, waiting for completion | Batch submission of consecutive pages, with a default limit of 64 pages. When the request buffer belongs to the DMA pool, it is directly passed to the spdk blob |
| Kernel submission and completion | Linux AIO's `io_submit` waits for completion through Photon | SPDK AIO bdev's `io_submit` allows disk owners to complete polling in the same thread and execute callbacks. |

The `PHOTON_ENABLE_URING=OFF` is used in production. When the CS starts up, Photon epoll is always selected. `file` initializes Photon libaio, and the SPDK mode automatically initializes bdev. For each actual CS instance, the entire process from startup, creation, 64 appends, 64 reads, to shutdown was tracked separately. `file` performed 269 `io_submit` operations, while `spdk-aio` performed 675 operations. Both had zero `io_uring_setup` and `io_uring_enter`. The counts include SPDK formatting and lifecycle IO. The data IO per request is shown in the table below. The option `--spdk-aio-interrupts` only changes the way waiting is handled. [System call records](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/io-engines.txt) · [CS initialization](../../../src/service/chunkserver_host.cc) · [Current file backend](../../../src/chunkserver/file_chunk_fs.cc) · [spdk blob submission and completion](../../../src/chunkserver/spdk_chunk.cc)

## SDK-to-ChunkServer measurements

2026-11-22, 20:34–20:36 Beijing time: Test two default allocation strategies that meet the repository's unified benchmark. From 20:37–20:38, check independent production processes. From 20:50–20:52, re-test throughput using the same capacity and pre-allocation strategy. The version is `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63`, with the current workspace changes. Release, Clang 16.0.6, libc++ 16, jemalloc, SPDK v25.09, and Photon `2c70e439` are used. Overwrite and fault injection are disabled. The KVM virtual machine has 32 Xeon Platinum 8582C vCPUs, Linux 5.15.120.bsk.3-amd64, and `/data00` is set to ext4. The client device is virtio-blk `/dev/vdb`. No PCIe NVMe is connected this time. [Binary fingerprints and time groups](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/run.json)

The throughput is measured in MiB per second, based on the median value of six rounds of measurements. Each group is pretreated with one additional round before the actual rounds begin. Each sample uses a new target. Both sides use the same `Create(capacity, preallocate=true)`, with a capacity equal to the number of bytes that each Chunk will contain after writing. The Create operation occurs outside the timing interval. QD1 consists of one Chunk, one producer, and one connection. QD8 consists of eight Chunks, eight producers, and eight connections. Each producer sends only one piece of data at a time, with a batch size of 1. The disk owner is bound to CPU core 8, while clients have access to CPUs 9–13. All tests are conducted using CS, and services are invoked via TCP. Data is written before reading it. Each piece of data is verified individually. The lifetime of these tests is determined by the persistent benchmark configuration. Both allocation strategies result in no busy retries or data I/O errors during the actual rounds. [Same pre-allocated results per round](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/matched-trials.csv) · [Default allocated results per round](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/unified-trials.csv)

| User request | file Append | spdk-aio Append | file Read | spdk-aio Read | Data submissions per Append, file / spdk blob |
|---|---:|---:|---:|---:|---:|
| 4 KiB, QD1 | 3.95 | 7.28 | 5.36 | 10.79 | 2.00 / 1 |
| 64 KiB, QD1 | 9.84 | 75.42 | 19.59 | 72.32 | 17.05 / 1 |
| 64 KiB, QD8 | 13.15 | 185.50 | 126.80 | 169.49 | 17.05 / 1 |
| 1 MiB, QD1 | 12.52 | 270.62 | 24.23 | 272.28 | 257.88 / 5 |

The number of data submissions for file is calculated by dividing the actual data IO bytes by 4,096, and libaio is called once per page. SPDK uses the spdk blob data submission count, and a single blob request may still be split at the kernel block level. In 64 KiB single Append operations, both methods write an average of 69,845 B to the data plane. File also copies the same amount of staging data, while SPDK counts this as zero. Page encoding and end-of-page processing also generate their own copies. For 4 KiB single Append operations, the CPU time for the process is approximately 142 µs for file and 432 µs for SPDK, including the embedded server and client. Default active polling consumes CPU resources. The median RSS sizes for independent production CSs after small IO writes are 32.35 and 111.39 MiB, respectively.[Phase count and CPU data](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/summary.json)

Separate processes ran the public `ChunkSdk` and the production `kytestore_chunkserver`. Both configurations used explicit preallocation. The test checked `O_DIRECT` on the actual data write file descriptor. Each configuration ran six times, with 1,024 operations per 4 KiB run and 192 per 64 KiB run. The table reports pooled per-call SDK P50 and P99 in ms. The test verified the reported start and EOF on 14,592 Appends. It also compared all 14,592 read results byte for byte before shutdown and again across 24 orderly restarts. A successful ordinary Append issues no additional per-call fsync. This test covers recovery after an orderly process shutdown. [Per-call latencies and verification logs](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/observations.tar.xz)

| User request, QD1 | file Append | spdk-aio Append | file Read | spdk-aio Read |
|---|---:|---:|---:|---:|
| 4 KiB | 1.002 / 1.967 | 0.525 / 1.094 | 0.862 / 1.863 | 0.356 / 0.879 |
| 64 KiB | 6.106 / 8.939 | 0.669 / 1.317 | 3.056 / 7.056 | 0.626 / 1.411 |

## Photon io_uring experiment

20:42–20:43, enabling io_uring for the same Photon in the independent build, with liburing 2.15 linked. The same executable uses `INIT_EVENT_EPOLL + libaio_pwritev/preadv` and `INIT_EVENT_IOURING + iouring_pwritev/preadv`. The same 64 MiB file is written directly, using an aligned iovec for the same set of offsets. The disk coroutine fixes the CPU to 8, and SQPOLL and IOPOLL are disabled. 8 and 68 KiB are close to the physical byte count commonly seen in requests of 4 and 64 KiB after encoding. After each write, fsync is performed, followed by byte-by-byte verification of reads. This barrier is not within the timing interval. Each verification coroutine resumes on the same native thread. System call tracking is performed in another independent round, and the io_uring group observed 138 `io_uring_enter` calls. This set of data covers Photon and file descriptors, while the SDK, RPC, and spdk blob are outside the timing range. [Photon's io_uring API](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/iouring-wrapper.h) · [Round-by-round Results](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/photon-trials.csv)

| Physical I/O | libaio write / read (MiB/s) | io_uring write / read (MiB/s) | Runs with higher io_uring throughput out of six, write / read |
|---|---:|---:|---:|
| 8 KiB, QD1 | 18.18 / 24.05 | 17.67 / 24.55 | 2 / 3 |
| 8 KiB, QD8 | 114.70 / 117.00 | 102.31 / 136.42 | 1 / 5 |
| 68 KiB, QD1 | 126.60 / 146.95 | 124.02 / 159.62 | 3 / 3 |
| 68 KiB, QD8 | 451.26 / 268.30 | 391.46 / 297.77 | 3 / 3 |

The write throughput for 8 KiB per path in P50/P99 scenarios has changed from 420/716 µs to 431/716 µs. The read throughput for 8 KiB per path has improved, while the write throughput has decreased. There is a significant fluctuation in the results for larger IO operations. The results on the virtual machine allow for evaluating benefits by request type. Previous tracking of single-path 4 KiB Append operations showed that most of the time for spdk blob submission to callback occurred within the interval from client block request issuance to completion.[Single-path Latency](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/summary.json) · [Block Request Latency Attribution](server-io.md)

## Engine selection and integration criteria

1. It is recommended to retain a set of persistent Chunk data implementation for `PhotonSpdkChunkFS`. Ordinary Linux development machines and virtual machines connect to file images, while bare-metal NVMe deployments connect to PCI addresses and namespaces. Both use spdk blobs, DMA, lifecycle, and recovery mechanisms. When migrating file data, first retain the directory ownership, disk identity, journal, and chunk meta checkpoints required for startup, then migrate tests that rely on ordinary Chunk files. The independent construction of the SDK can be retained. The existing `.chunk` directory and SPDK blobstore images use their respective container layouts. [Startup Code](../../../src/service/chunkserver_host.cc) · [SPDK NVMe Driver](https://spdk.io/doc/nvme.html)
2. To use io_uring on images, the appropriate interface is the block device driver provided by SPDK, which is submitted and processed by the existing disk owner. Turning on the io_uring compilation option in Photon only makes the explicit io_uring API available in Photon. PCIe passthrough NVMe is handled asynchronously through the user-space hardware queue. The Photon network engine for RPC can be evaluated independently. [SPDK AIO Implementation](https://github.com/spdk/spdk/blob/v25.09/module/bdev/aio/bdev_aio.c) · [Photon Engine Initialization](../../../src/service/chunkserver_host.cc)
3. At 20:48 the production CS object files were relinked with the unmodified SPDK v25.09 uring bdev in place of the AIO attachment. The module advertised Read and Write. FLUSH returned `ENOTSUP`, and CS exited with code 2 before opening its listener, as expected. The upstream uring module also falls back to an ordinary open if `O_DIRECT` fails. Integration requires direct I/O and a working fsync barrier that propagates its result. Then test full queues, short submissions, Seal, repair installation and crash recovery. Compare SDK P99, throughput and CPU per operation on the same spdk blobs before deciding whether to replace AIO. [Startup probe](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/io-engines.txt) · [SPDK uring open logic](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c#L84-L100) · [Supported SPDK uring operations](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c#L648-L663)

## Reproduction

Archive provides SDK-driven, Photon-driven versions with both engines, independent CS tracing, SPDK-mounted probes, and summary scripts. Original packets retain commands, timing, and logs from both preheating and final rounds. Run `python3 summarize.py RAW_DIR OUTPUT_DIR` in the original packet directory structure to regenerate tables from individual data points. The following commands are used to BUILD with Release Ninja in the repository root directory: `BUILD` points to the production BUILD directory, and `OUT` points to the created private directory. For standalone installation of libc++ or libaio, set the corresponding header files and library search paths. [Drivers and reproduction scripts](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/reproduce.tar.gz) · [Raw records](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/observations.tar.xz) · [Compilation conditions](../../publish/build.md)

```sh
tar -xf tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/reproduce.tar.gz -C "$OUT"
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
