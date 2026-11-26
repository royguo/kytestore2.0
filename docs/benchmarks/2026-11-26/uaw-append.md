# 4 KiB EC_UAW Append latency and stripe encoding

On November 26, 2026 (UTC+8), the median synchronous 4 KiB Blob Append fell from 543 to 157 µs on a single-host 8+3 UAW cluster. The client waited for each Append receipt before sending the next request. The optimization reuses the acknowledged tail's SHA-256 state, computes the packet offset once per contiguous span when generating parity, and reserves space for the redo trailer in its final buffer.

The baseline SDK used revision `67177e3`. Its executable text matched the locally packaged baseline byte for byte. The optimized source was `d1963c0`. Both clients used the same underlying Chunk Client shared library, Linux 5.15.120, Clang 16, libc++, OpenSSL 3.0.18 and an Intel Xeon Platinum 8582C virtual machine with 32 available logical CPUs. Both benchmark drivers used `-O3` and the system allocator.

## Public SDK latency

One RS, two MS processes and 14 CS processes ran on loopback TCP with MySQL 8.4. The CS processes used separate SPDK AIO images on an ext4 test volume backed by a shared virtual block device. Each new Blob used 64 MiB physical Chunk capacity, a 512 KiB stripe, eight data units, three parity units and three redo units. Six paired runs alternated which SDK went first. Each run wrote four stripes of deterministic data and excluded the first stripe from timing. Closing, reopening and comparing all 2 MiB against the input succeeded for every Blob.

| SDK revision | Measured calls | Median | P95 | P99 | Mean |
|---|---:|---:|---:|---:|---:|
| `67177e3` | 2,304 | 543 µs | 1,592 µs | 3,749 µs | 681 µs |
| `d1963c0` | 2,304 | 157 µs | 751 µs | 1,465 µs | 252 µs |

Every pair showed a lower median. The optimized run medians ranged from 152 to 322 µs. These measurements cover a single writer at queue depth one. Peak throughput and physical NVMe latency require separate measurements. [Per-call offsets and durations, gzipped CSV](../../../tests/benchmarks/results/2026-11-26-uaw-append/append.csv.gz)

## Isolated encoder

The encoder processed one untimed warm-up stripe and 36 measured stripes per sample, pinned to one logical CPU. Each row gives the median of seven alternating samples and the elapsed time to assemble one complete 512 KiB stripe. The timed loop includes tail bookkeeping, parity, SHA-256 and redo construction. CRC32C over all emitted protection buffers of the warm-up stripe matched between builds for each request size.

| Append size | Appends per stripe | Baseline | Optimized | Speedup |
|---|---:|---:|---:|---:|
| 4 KiB | 128 | 37.76 ms | 5.92 ms | 6.38× |
| 64 KiB | 8 | 15.83 ms | 5.71 ms | 2.77× |
| 512 KiB | 1 | 3.22 ms | 1.22 ms | 2.63× |

At 4 KiB, the first 127 appends publish a tail digest. Hashing every prefix processes 31.75 MiB per stripe. Extending the last acknowledged digest processes 508 KiB. Preparing a write leaves that acknowledged state available for a retry. The last append emits full-stripe parity and needs no tail digest.

In a five-sample isolation run, moving just the packet-offset calculation outside the innermost parity loop reduced the full-stripe case from 3.22 to 1.20 ms. The same change took the 4 KiB case to 29.12 ms. The rest of the small-Append gain includes incremental hashing and redo buffer construction. [Encoder timings and output checksums](../../../tests/benchmarks/results/2026-11-26-uaw-append/encoder.csv)

## Reproduction

Configure a Release build for the benchmark drivers with `KYTE_BUILD_BENCHMARKS=ON` and `KYTE_PROCESS_ALLOCATOR=system`. The public SDK driver takes the RS endpoint and a fresh Blob name. It checks all offsets and readback before writing the timing samples to stdout. The encoder driver takes the Append size in bytes and the number of stripes. For a baseline checkout, compile the same encoder driver against the old encoder and omit the single `encoder.Acknowledge(step)` call. [Public SDK driver](../../../tests/benchmarks/blob_append_bench.cc) · [Encoder driver](../../../tests/benchmarks/uaw_encode_bench.cc)

```sh
cmake --build build --target blob_append_bench uaw_encode_bench
build/blob_append_bench "$RS_ENDPOINT" "$NEW_BLOB_NAME" > append.csv
build/uaw_encode_bench 4096 36
build/uaw_encode_bench 65536 36
build/uaw_encode_bench 524288 36
```
