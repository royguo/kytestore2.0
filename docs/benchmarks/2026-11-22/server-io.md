# Server-side I/O latency for single-flight 4 KiB Append

During default polling, the time taken for the submission from spdk blob to the callback accounts for **94.8%** of the total time. Among the 9,216 requests, 9,209 did not involve any exit of the Linux thread from the disk owner during the client block request issuance process. The backend P50 for these requests still took 356.9 µs. The server-side submission, device waiting, completion, and request coroutine recovery can be verified individually. [Individual results](../../../tests/benchmarks/results/2026-11-22-server-io/policy-io.csv.gz) · [Quantiles and scheduling statistics](../../../tests/benchmarks/results/2026-11-22-server-io/policy-summary.json)

## Measurement conditions

- 2026-11-22, 18:19:52–18:21:17 Beijing time. Comparing the results of polling and completion notifications. From 18:23:39 to 18:25:00, comparing the positions associated with each “owner”. Each group of experiments consists of six rounds of rotation. Each condition involves 1,536 records per round. A preliminary check was conducted on the data collection process. There were a total of 110,592 append operations in both groups of experiments. For each record, the offset and EOF values were checked. Each instance was read byte by byte after writing and restarting. All 72 restarts passed the verification. [Versions, binary SHA-256, and round-time](../../../tests/benchmarks/results/2026-11-22-server-io/run.json)
- Local `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` has made changes to the workspace. Release, Clang 16.0.6 + libc++ 16, jemalloc, SPDK v25.09, Photon submitted `2c70e439`, wire v15. Fault injection and coverage were disabled. The independent SDK communicates with the production ChunkServer via loopback TCP. A single pre-allocated Writable Chunk, single connection, single producer, QD1, batch size 1. The host maintains tasks to start as configured, with a checkpoint interval of 60 seconds and a metrics interval of 30 seconds. Each round starts with a new Chunk, and Create, data construction, and verification occur outside the Append timing interval.
- It's a KVM virtual machine, with 32 vCPUs. The processor used is Xeon Platinum 8582C, and the operating system is Linux 5.15.120. The private image has a size of 128 MiB. The image is stored in `/data00`. The file system used is ext4. The device used is virtio-blk `/dev/vdb`. The PCI ID of this device is `1af4:1042`. Every time the machine starts up, the write descriptor for the image is checked and activated with `O_DIRECT`. There is no separate fsync operation when performing normal append operations. The client machine does not have access to NVMe-related features. It's not possible to determine the media type and persistence time of the host machine based on this measurement.

## How the server submits I/O

The request coroutine enters ChunkFS and calls `spdk_blob_io_write` on the disk owner. The Linux AIO bdev constructs a `pwritev` and submits it via Linux `io_submit`. While waiting for a semaphore, the Photon poller coroutine on the same native thread calls `spdk_thread_poll`. After the Linux AIO's completion event yields results, SPDK calls back to ChunkFS layer by layer, and then wakes up the request coroutine. The default strategy involves polling when there is unfinished I/O, and using the sleep interval only when idle. After setting `--spdk-aio-interrupts`, the owner can wait for the SPDK completion descriptor. [Server submission and polling](../../../src/chunkserver/spdk_chunk.cc) · [SPDK AIO bdev](https://github.com/spdk/spdk/blob/v25.09/module/bdev/aio/bdev_aio.c) · [AIO patch for this project](../../../cmake/spdk-v25.09-aio.patch)

Photon comes with two optional encapsulation methods. bdev encapsulates the SPDK app on independent native threads and submits requests via messages. NVMe encapsulates the polling of NVMe qpair within Photon coroutines. The current version of Photon disables `PHOTON_ENABLE_SPDK`, allowing ChunkFS to directly drive its own SPDK thread and blobstore. RTC is handled by the same disk owner at all three stages: submission, callback, and recovery in user mode. [Implementation of Photon bdev](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/spdkbdev-wrapper.cpp) · [Implementation of Photon NVMe](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/spdknvme-wrapper.cpp) · [SPDK thread model](https://spdk.io/doc/concurrency.html)

## Latency breakdown with default polling

The owner was pinned to CPU 8 and the independent client to CPUs 9–11. The table uses µs. The first three rows use consecutive monotonic timestamps from the same request, so their means can be added. Each column’s percentiles were calculated independently.

| Phase | Mean | P50 | P95 | P99 |
|---|---:|---:|---:|---:|
| spdk blob submission → Client block request issuance | 2.96 | 2.83 | 3.70 | 4.65 |
| Client block request issuance → Completed | 321.30 | 333.93 | 466.61 | 571.87 |
| Guest block request completes → ChunkFS receives the SPDK callback | 14.59 | 12.51 | 24.19 | 35.24 |
| **spdk blob submission → callback** | **338.86** | **356.96** | **492.05** | **608.89** |
| Callback → Request coroutine resumes, single line | 0.96 | 1 | 1 | 2 |

During the submission phase, the P50 time before entering `io_submit` is 0.64 µs, and the time from system call entry to block request issuance is 2.17 µs. The total time of 12.51 µs includes processing by Linux, visibility of AIO completion, retrieval of completion by owner, and SPDK callback. The independent times of each step within this boundary have not been measured. The block device phase includes the virtio queue, virtualization backend, and notification of completion back to the client. There are no observation points within the host machine.

Taking the second round with `trace_id=7000569`, the actual value is **3.191 + 330.256 + 23.517 = 356.964 µs**. Both the Linux submission thread and the ChunkFS callback thread have the TID 955908, and this thread was not interrupted during the entire interval. The CPU 14 received the block completion notification, and the CPU 8 executed the SPDK callback. Observing the maximum value across the entire window may mask the cause of the issue. In the default polling group, there is a block request that takes 230 µs to complete, and the callback is executed approximately 4.90 ms after the block is completed. No record shows that the owner was interrupted by Linux during this period. The client data is insufficient to determine the specific cause of this anomaly.[Individual observations](../../../tests/benchmarks/results/2026-11-22-server-io/policy-io.csv.gz)

Each user request carried 4,096 B, and the layout provided 4,082 B of payload per page. With default polling, each of 9,216 requests issued one spdk blob data submission. Of those, 9,186 wrote 8 KiB and 30 wrote 12 KiB. Linux issued one block request in 9,180 cases and two in 36. For two requests, the table measures wall time from the first dispatch to the last completion. Restricting the sample to a single block request still placed 94.8% of the time at the block device. [Physical requests and bytes by run](../../../tests/benchmarks/results/2026-11-22-server-io/policy-trials.json)

## Completion notification and CPU affinity

| P50 / P99 (µs), 9,216 operations per configuration | Default polling | Completion notification |
|---|---:|---:|
| Only server-side trace, spdk blob submission → Callback received | 256.66 / 561.69 | 425.97 / 775.21 |
| Record kernel events simultaneously, spdk blob submission → Callback received | 356.96 / 608.89 | 433.36 / 781.88 |
| Record kernel events simultaneously, block completion → Callback received | 12.51 / 35.24 | 32.93 / 328.32 |
| Time when the owner is not on the CPU after the block is completed. | 0 / 0 | 29.91 / 311.06 |
| Requests where the owner exits during submission to the callback. | 7 / 9,216 blocks. | 9,216 / 9,216 blocks. |

Completion notifications allow the owner to sleep during IO waiting periods, overlapping with the device's working time. After only checking block completion, the notification mode still shows a significant wake-up latency. The default polling results show that the block device time accounted for in six collections is 91.8%–95.9%. There is a clear time difference between the operation of collecting kernel events and the operation of only generating server-side traces. The latter should be used to estimate regular backend latency, while the same kernel events can be used to determine processing times. When all individual trace calls are disabled, the P50/P99 values for the polling group are 479.26/953.99 µs.[Results of polling and completion notifications.](../../../tests/benchmarks/results/2026-11-22-server-io/policy-summary.json)

In the second set of experiments, the same virtio queue was used, with CPU 8 and CPU 14 taking on the role of owners in sequence. The IRQ 64 of this queue was handled by CPU 14. The clients in both positions used the same CPU, while the collector was bound to CPU 20. The collected logs were written to tmpfs, and the AIO image remained on the `/data00` disk.

| Default polling, P50 / P99 (µs) | owner CPU 8 | owner CPU 14 |
|---|---:|---:|
| Block completion → callback, kernel event collection. | 22.62 / 33.00 | 3.70 / 13.88 |
| spdk blob submission → callback, only server-side trace. | 385.52 / 611.69 | 234.62 / 426.96 |
| Normal SDK call round-trip, disabling individual trace and kernel collection. | 530.12 / 993.14 | 706.46 / 1,185.82 |

In all six runs, pinning the owner to CPU 14 reduced backend P50 and P99 but increased ordinary request round-trip P50 and P99. In traced requests without kernel event collection, the median per-request time outside the server trace increased from 217.69 µs to 382.62 µs. Its component costs remain unmeasured. Requests on CPU 14 also used kernel workers. Across the full I/O interval the median time the owner spent off CPU was only 1.33 µs. Keep default polling for low-latency workloads and leave owner affinity configurable. When choosing placement, measure both application round trips and storage callback latency. Physical NVMe requires a separate passthrough measurement. [Affinity summary](../../../tests/benchmarks/results/2026-11-22-server-io/affinity-summary.json) · [Per-request affinity results](../../../tests/benchmarks/results/2026-11-22-server-io/affinity-io.csv.gz)

## Reproduction and verification

The archive includes SDK driver source files, running scripts, server traces at the same clock, block events filtered by physical sectors of test images, and owner scheduling events. Each collection condition is recorded by serial number, start and end time, native TID, sectors sent and completed, and actual byte count. The analyzer checks the sum of each segment, including all officially collected samples. The application endpoint and perf use the same `CLOCK_MONOTONIC`. The Linux kernel's scheduling records only cover client scheduling. [Running scripts and analyzers.](../../../tests/benchmarks/results/2026-11-22-server-io/reproduce.tar.gz) · [Original observations.](../../../tests/benchmarks/results/2026-11-22-server-io/observations.tar.xz)

When running from the root directory of the warehouse, `BUILD` points to the Release directory containing the production ChunkServer and Client, while `OUT` points to an empty directory that has been created. The machine must have the necessary CPU resources, access to perf tracepoints, and a local file system that supports FIEMAP.

```sh
RESULTS=tests/benchmarks/results/2026-11-22-server-io
tar -xf "$RESULTS/reproduce.tar.gz" -C "$OUT"
clang++-16 -stdlib=libc++ -std=c++17 -O2 -Iinclude "$OUT/standalone-client.cc" \
  -L"$BUILD" -Wl,-rpath,"$BUILD" -lkytestore_client -o "$OUT/driver"
python3 "$OUT/collect.py" "$BUILD" "$OUT/driver" "$OUT/policy" --period 1
python3 "$OUT/analyze.py" "$OUT/policy" "$OUT/policy-analysis"
# Choose a fresh directory on tmpfs for the affinity experiment.
python3 "$OUT/collect.py" "$BUILD" "$OUT/driver" "$TMPFS_OUT/affinity" --period 1 --affinity
python3 "$OUT/analyze.py" "$TMPFS_OUT/affinity" "$OUT/affinity-analysis"
```
