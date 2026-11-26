# io_uring under high concurrency

2026-11-22, Beijing time 21:16–21:42. The production ChunkServer continues to use SPDK AIO. Based on the SDK peak throughput, both 4 KiB append and read operations are outperformed by AIO. io_uring has been shown to improve latency for shorter workloads, and Photon direct file IO has practical benefits. The throughput for 64 KiB high-concurrency reads is almost the same for both engines.

## SDK to spdk blob

Each SDK call waits synchronously for completion, with each call thread corresponding to a Chunk. The SDK uses TCP, and persistent data is stored in independent AIO images. Both groups use the same Photon epoll, RPC, verification, DMA, spdk blob, and owner for callback operations. The AIO group uses production Linux AIO bdev, while the io_uring group uses experimental bdev only when the device is connected in the benchmark program. Each startup checks the `O_DIRECT` of the actual data FDs. Each cell represents the median throughput over six rounds, measured in MiB/s, with the order being **AIO / io_uring**. The default maximum IO limit for devices in transit is 32. [Data for each round of SDK](../../../tests/benchmarks/results/2026-11-22-io-depth/sdk-trials.csv)

| SDK concurrency | 4 KiB Append | 4 KiB Read | 64 KiB Append | 64 KiB Read |
|---:|---:|---:|---:|---:|
| 1 | 6.9 / 6.5 | 9.3 / 9.9 | 74.3 / 82.9 | 77.0 / 115.2 |
| 8 | 37.8 / 35.7 | 47.8 / 46.0 | 182.1 / 182.7 | 169.3 / 169.4 |
| 16 | 71.4 / 63.0 | 80.6 / 81.2 | 187.1 / 191.0 | 169.6 / 169.3 |
| 32 | **106.4 / 82.3** | **102.4 / 88.0** | **200.0 / 205.0** | 169.9 / 169.6 |
| 64 | 92.4 / 75.5 | 89.1 / 83.0 | 197.6 / 203.0 | **170.0 / 170.2** |

With 32 concurrent requests and 4 KiB append operation, the P99 time is 2.11/2.49 ms, and the total CPU usage is 59.7/72.7 µs per request. In this case, AIO has consistently led in write throughput over six rounds, and in read throughput, it led for five out of six rounds. When 64 SDK calls are in transit, the median peak device throughput for 4 KiB append operation is 30/32, and for 64 KiB, it is 32/32. [P50, P99, CPU, and queue peak values at each concurrency point](../../../tests/benchmarks/results/2026-11-22-io-depth/summary.csv)

## Longer workloads and deeper device queues

Fixed 64 SDK call threads, increasing the number of requests per stage from 4 KiB per round from 4,096 to 16,384, and increasing the size of 64 KiB from 2,048 to 4,096. The maximum number of requests in transit for devices is set to 32 and 64 respectively. The format remains **AIO / io_uring**. The P99 value in the table is the median of P99 values for each round of SDK requests. The CPU includes SDKs, RPC, and storage threads within the same process.[Data for long load in each round](../../../tests/benchmarks/results/2026-11-22-io-depth/sdk-steady-trials.csv)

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

## Direct file I/O with Photon

Test the submission capability of the same Photon program on ext4 files separately. On CPU 8, coroutines call vectored read/write functions of Photon libaio and io_uring. All operations are verified with thread IDs. The same pre-filled 544 MiB file is used to verify the read-back data. 8 KiB and 68 KiB correspond to the common physical page transfer sizes of 4 KiB and 64 KiB requested by users. The results show **Physical** MiB/s, while the SDK table shows **User** MiB/s. [Direct IO per round of data](../../../tests/benchmarks/results/2026-11-22-io-depth/direct-trials.csv)

| Device concurrency | 8 KiB write | 8 KiB read | 68 KiB write | 68 KiB read |
|---:|---:|---:|---:|---:|
| 1 | 18.6 / 19.2 | 25.5 / 24.8 | 121.3 / 122.0 | 144.4 / 141.9 |
| 8 | 112.0 / 106.6 | 111.5 / 124.5 | 182.2 / 183.7 | 179.8 / 179.8 |
| 16 | 189.1 / 195.9 | 79.1 / 220.9 | 181.9 / 183.1 | 180.0 / 179.8 |
| 32 | 188.8 / 322.8 | 79.7 / 188.0 | 181.4 / 184.1 | 179.8 / 179.8 |
| 64 | 191.6 / 358.9 | 79.0 / 181.0 | 181.8 / 183.5 | 179.9 / 179.8 |
| 128 | 191.9 / 359.7 | 79.5 / 181.3 | 181.8 / 183.7 | 179.9 / 179.9 |
| 256 | 194.3 / 276.7 | 79.3 / 180.9 | 183.3 / 187.0 | 179.8 / 180.0 |

The 8 KiB of QD128 writes to io_uring with a speed of 87%, and the read speed is 2.28 times faster. Both groups of SDK comparisons retain the Photon epoll, and data IO is submitted by SPDK. Changing only the Photon event engine does not alter the existing SPDK AIO bdev disk submission path. The PCIe NVMe path directly submits requests to the controller, and true disk performance requires independent measurement.[Production Photon entry](../../../src/service/chunkserver_host.cc) · [SPDK block device description](https://spdk.io/doc/bdev.html)

## Environment, limitations and reproduction

- The baseline is based on the local environment with `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` and modifications to the workspace. The release version includes Clang 16.0.6, libc++ 16, jemalloc, Photon `2c70e439dd1c`, SPDK v25.09, and a trial version of liburing 2.15. The host-visible device is KVM's virtio-blk, with Linux 5.15.120, 32 vCPUs, and the disk is mounted as ext4 on `/data00`. The SDK is allocated to CPUs 9–15, while the disk owner is on CPU 8. During testing, other CPUs were used for local compilation. [Beijing time, version, and binary SHA-256](../../../tests/benchmarks/results/2026-11-22-io-depth/run.json)
- Each condition is preheated once, followed by six runs. In each run, the order of test cases is shuffled, and which engine is tested first is alternated. The SDK benchmark uses real TCP, spdk blob, and image data, while the lifecycle journal uses an in-memory fixture. Times for operations such as Create, Format, fsync, and exit are not included in the two sets of SDK read/write timers. The six runs yielded a total of 1,514,496 SDK operations. All successful Read operations were compared with the reference data, and each call was verified through an RPC. Busy retries, stage IO errors, and the number of bytes in staging copies were all zero. There were 3,588,096 direct IO operations in the sixth run. The 68 KiB, QD1, and 128 small hangups in the sixth run overlapped briefly, affecting only these low-concurrency samples. Previous single-path comparisons involved separate SDK/CS processes and kernel submission tracking. [This experiment's log and segmented count](../../../tests/benchmarks/results/2026-11-22-io-depth/observations.tar.xz) · [Previous independent process measurement](file-spdk-aio-uring.md)
- SPDK v25.09 Original Version: Uring bdev lacks the FLUSH required for the production lifecycle. The experimental program links this module separately, forcing direct open, and includes the `IORING_OP_FSYNC` with drain. The queue is updated according to the actual number of submissions. The experimental version is only used for performance comparison. The semantics of device errors and recovery still require independent verification.[Upstream module](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c) · [Experimental-driven, patch, and summary scripts](../../../tests/benchmarks/results/2026-11-22-io-depth/reproduce.tar.gz)
- AIO build passed 50 regression tests, fault injection build passed 53 tests, and standalone build without SPDK passed 36 tests. 24 random downtime and damage checks, as well as 20 replica repair observations, all passed. PCIe paths have been verified and configured, disks have been pre-checked and driver links have been established. Actual IO performance will be subject to acceptance by the target host.[Acceptance records](../../../tests/benchmarks/results/2026-11-22-io-depth/validation.json)
- When performing complex statistics, simply point the `summarize-depth.py` file in the reproduction package to the current raw data directory. Photon records each timing separately by round, size, concurrency, engine, and operation. Each file is organized in little-endian 32-bit nanoseconds, sorted by request sequence.[Sequential direct IO latency](../../../tests/benchmarks/results/2026-11-22-io-depth/direct-latencies.tar.xz)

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
