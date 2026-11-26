# Effect of io_uring submission timing on ChunkServer

2026-11-22 22:55–22:56 (Beijing time), testing three image implementations for the same SDK → TCP → ChunkFS → spdk blob link. SPDK AIO calls Linux `io_submit` when processing requests. In SPDK v25.09, the uring bdev prepares the submission queue entries (SQE) before the next bdev poll calls `io_uring_submit`. The experimental version attempts to submit immediately after preparing each read/write SQE, continuing with the original completion polling, CPU binding, and storage semantics. [SPDK AIO source code](https://github.com/spdk/spdk/blob/v25.09/module/bdev/aio/bdev_aio.c) · [SPDK uring source code](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c)

## Comparison on the same SDK path

32 SDK threads, 32 connections, accessing 32 Chunks respectively. The maximum number of Chunks that the device can process simultaneously is 32. The numbers in the table represent the median of six formal rounds. The running order is adjusted in each round, with each of the three engines and the six possible arrangements being used once. The throughput is calculated in user bytes. The CPU includes both the SDK and the server. The backend time is measured from the submission of ChunkFS to the receipt of the SPDK callback, with the average value taken from the sampled requests in each round. [Round-by-round Results](../../../tests/benchmarks/results/2026-11-22-uring-submit/trials.csv)

| Engine and submission timing | 4 KiB Append MiB/s | 4 KiB Read MiB/s | 64 KiB Append MiB/s | 64 KiB Read MiB/s | Backend time per 4 KiB Append (µs) | Process CPU per 4 KiB Append (µs) |
|---|---:|---:|---:|---:|---:|---:|
| SPDK AIO, submits immediately upon request | 98.2 | 97.7 | 204.7 | 169.9 | 404.2 | 63.2 |
| SPDK io_uring, submits at the next polling time | 83.3 | 87.8 | 207.0 | 170.1 | 527.2 | 72.3 |
| SPDK io_uring, attempts to commit as soon as a request is received | 97.3 | 98.5 | 214.1 | 170.1 | 415.2 | 64.4 |

Two implementations achieved 4 KiB read and write operations with immediate submission leading in all six rounds. The SDK P99 for 4 KiB Append reduced from 2.49 ms to 2.12 ms, while AIO achieved 2.11 ms. This indicates that the timing of submission can explain most of the throughput differences at this concurrency point. The production version still uses SPDK AIO. Performance at deeper queues, high loads, and with real PCIe NVMe requires measurement on each path.[Previous concurrency curve](io-uring-queue-depth.md)

## Waiting before submission

Another separate diagnostic binary is used to fill in the SQE during the original uring bdev process, and the SPDK clock is read when `io_uring_submit` is called. The actual number of 8 KiB requests transmitted is counted, and the number of submissions in this round is measured. Each item in the table is the median of the average values over six rounds. Neither of the two uring binaries used for throughput comparison includes this measurement point.[Timing before committing](../../../tests/benchmarks/results/2026-11-22-uring-submit/before-submit.csv)

| 8 KiB physical I/O | Hits per run | Mean operations per batch | SQE ready to submission attempt (µs) | Submission call itself (µs) |
|---|---:|---:|---:|---:|
| Writing | 4,096 | 15.5 | 53.9 | 24.5 |
| Read | 4,064 | 15.3 | 19.4 | 24.0 |

4,096 entries, each with a size of 4 KiB, result in a total user data size of 16 MiB. All three configurations write 32 MiB to the spdk blob, with each entry having a single data submission. The last read of each chunk can reuse the tail page. The remaining 32 entries each generate 4 KiB of physical IO. The time taken for each submission in the table is calculated based on the entire batch of requests that originated that call. Early submissions can also affect the rate at which the device receives requests. Therefore, 53.9 µs cannot be used to evenly distribute the total backend time difference between the two strategies.

## Conditions and reproduction

- Local `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` has made changes to the workspace. Clang 16.0.6, libc++ 16, Release, Photon `2c70e439dd1c`, SPDK v25.09, liburing 2.15. The KVM target's `/data00` is an ext4 file system for virtio-blk. The disk is located on CPU 8, and the SDK is on CPUs 9–15. No PCIe NVMe devices were used in this operation. [Version, binary fingerprint, and runtime](../../../tests/benchmarks/results/2026-11-22-uring-submit/run.json)
- Each group is preheated first, and in total six rounds of testing cover 184,320 SDK requests. Each read operation compares user data, and each request involves an RPC call and a spdk blob data submission. All three engines verify `O_DIRECT`, with no IO errors, Busy retries, or staging copies. The lifecycle journal within the benchmark is a memory-based fixture, and timing only covers standard Append and Read operations. [Logs and segment counts for each round](../../../tests/benchmarks/results/2026-11-22-uring-submit/logs.tar.xz)
- Two uring binary versions are linked separately to the previously used comparison experiment bdev. These versions include real fsync, forced direct open, and partial commit count processing. The immediate commit version only attempts to commit after the read/write SQE is enqueued. The remaining entries are still processed through polling. The scope of this comparison includes normal read/write performance.[Reproduction script and patches](../../../tests/benchmarks/results/2026-11-22-uring-submit/reproduce.tar.gz)

In the directory where the decompiled package is located, use the Ninja Release build with SPDK enabled to run the build. Set the `SCRATCH` as the temporary directory for the target storage mount point, and `OUT` as the new result directory.

```sh
mkdir -p "$OUT"
python3 variants.py "$BUILD" "$SPDK_ROOT" "$URING_PREFIX" "$PWD/support" "$OUT"
python3 compare.py "$OUT/results" "$BUILD/chunkserver_bench" "$OUT/poll/binary/chunkserver_bench" "$OUT/at_enqueue/binary/chunkserver_bench" --scratch "$SCRATCH"
python3 queue-timing.py "$BUILD" "$SPDK_ROOT" "$URING_PREFIX" "$PWD/support" "$OUT"
python3 observe.py "$OUT/timing/binary/chunkserver_bench" "$OUT/timing-results" --scratch "$SCRATCH"
```
