# Native AIO submission latency investigation (2026-11-16)

Archived on 2026-11-16. The daily report lists the revisions, storage media and raw measurements for each run. [Daily benchmark record](README.md)

## Result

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

### Follow-up OS scheduling evidence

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

## Method and overhead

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

- [Timing CSV](../../../tests/benchmarks/results/aio-submit-20261116.csv)
- [Timing metadata/counters](../../../tests/benchmarks/results/aio-submit-20261116.log)
- [Usage-counter timing CSV](../../../tests/benchmarks/results/aio-submit-rusage-20261116.csv)
- [Per-submit scheduling counters](../../../tests/benchmarks/results/aio-submit-rusage-20261116.log)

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

## Design implications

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
