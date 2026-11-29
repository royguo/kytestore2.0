# EC encoding and small Appends

CPU cost of encoding and end-to-end SDK Append latency. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| d9baad1 scalar and ISA-L builds | [SDK EC encoding and Append](#isa-l-encoder) | 2026-11-27 |
| 67177e3 and d1963c0 | [4 KiB EC_UAW Append latency and stripe encoding](#uaw-append) | 2026-11-26 |

<a id="isa-l-encoder"></a>

## d9baad1 scalar and ISA-L builds · SDK EC encoding and Append

Measured on 2026-11-27.

On November 27, 2026, the median time to encode a complete 512 KiB stripe fell from 1,191.53 to 16.84 microseconds. On the live cluster, serial full-stripe Append P50 fell from 2.621 to 1.215 milliseconds. At 4 KiB the pooled P50 moved by 1.1%, with different directions across individual pairs.

### Encoding one 512 KiB stripe

| Application Append size | Appends per stripe | Scalar µs/stripe | ISA-L µs/stripe | Speedup |
|---|---:|---:|---:|---:|
| 4 KiB | 128 | 5,964.36 | 849.52 | 7.02× |
| 64 KiB | 8 | 5,641.79 | 573.47 | 9.84× |
| 512 KiB | 1 | 1,191.53 | 16.84 | 70.75× |

The small-Append rows include every intermediate redo and the work of closing the stripe. Each row matched the baseline checksum in every run. [All encoder trials](samples/ec-encoding/isa-l-encoder.csv)

### Serial public SDK Append

| Append size | Timed calls per build | Scalar P50 / P99 | ISA-L P50 / P99 | Scalar / ISA-L useful MiB/s |
|---|---:|---:|---:|---:|
| 4 KiB | 2,688 | 0.654 / 2.226 ms | 0.647 / 1.481 ms | 5.28 / 5.62 |
| 512 KiB | 217 | 2.621 / 4.240 ms | 1.215 / 2.263 ms | 185.58 / 392.27 |

The table pools all seven paired trials for each size. P99 uses the nearest rank. Useful throughput divides the application payload by the sum of timed Append calls. All 28 Blobs reopened and matched the input. Full-stripe P50 improved in all seven pairs. Four of seven 4 KiB pairs improved at P50. An ordinary small Append can duplicate a delta without encoding, while occasional snapshots and stripe closure pay the encoding cost. The full-stripe P99 has 217 observations per build. [Individual and pooled Append trials](samples/ec-encoding/isa-l-append.csv)

### Revisions and environment

The scalar baseline was `d9baad1e8351541a95ad80066f858681f0024428`. The candidate was that source tree with the ISA-L writer change. Both production builds used Clang 16, libc++, Release `-O3` and disabled fault injection. The host was a 32-vCPU Intel Xeon Platinum 8582C KVM guest running Linux 5.15.120. The candidate linked ISA-L 2.31.0 from the SPDK checkout.

| Build | Public SDK SHA-256 | Standalone encoder executable SHA-256 |
|---|---|---|
| Scalar | `8176178a45ff657efbe35e707624a22d8a30acd5e90884d78dcb0ad6e71a99d5` | `e07db16ef42be4833f599d442f5545d1ec4c154e9b7dcff7a2ded57962162802` |
| ISA-L | `0d5c1271c5ca490e5a7e9092a0bc62e0561241781ac34a1986c25ab3625c1b9e` | `fdf226f37dde04ca2de90ae257ab25dc9697ab3234fe5e11e5d7e59d2b976495` |

### Measurement method

The standalone encoder used 8+3 UAW, a 512 KiB logical stripe and 64 KiB fragments. Each process ran on the same pinned vCPU, computed a verification checksum over one warm stripe, and timed 120 further stripes. Seven paired process runs alternated the ordering of the two builds. The timed path includes output allocation, tail hashing and redo construction where applicable. The benchmark reuses one stripe of input, which fits in the CPU cache. [Encoder driver](../../tests/benchmarks/uaw_encode_bench.cc)

In a separate profile with full-stripe Appends, 1,418 of 1,426 scalar user CPU samples were in the bytewise accumulation loop. In the candidate, 341 of 509 samples mapped to the inner loop of ISA-L's three-output AVX-512 GFNI kernel and 105 to libc's memset. This profile used a 997 Hz software CPU clock. The sample counts describe each build's own encoding time. [Writer implementation](../../src/sdk/stripe_encoder.cc)

The live test used one RS, two MS processes, MySQL and 14 CS processes over loopback. Each CS had its own 256 MiB SPDK AIO image on one shared ext4 virtual block device. Each trial created a fresh 8+3 UAW Blob, appended deterministic data one call at a time, checked each returned offset and length, then closed and reopened the Blob and compared every byte using PRead. Each small-write trial wrote four stripes. Each full-stripe trial wrote 32. The first stripe warmed the placement, connections and allocations and was excluded from latency and throughput. Both libraries used the same candidate benchmark executable and servers. This setup measures serial SDK latency on one host. [Append driver](../../tests/benchmarks/blob_append_bench.cc)

### Correctness checks

The encoder test compared full parity byte-for-byte with the scalar equations for all 1,023 supported AW geometries and compared UAW snapshot records for all 671 supported UAW geometries. It varied the cached/input boundary and reconstructed three missing data fragments in 8+3 using the production decoder. The test passed with both backends. The public SDK exposed the same 27 ELF symbols as the baseline. [Encoder test](../../tests/ut/stripe_encoder_test.cc)

All 71 unit-suite cases passed with Clang and libc++, including the live MySQL and SPDK cases. The first run of the file-backed cases reached the host volume's 90% write watermark. They ran on an ext4 fixture with sufficient free space for the passing suite. SDK chaos passed 60 trials across three seeds. An independent seven-CS cluster covered all 14 fault scenarios with seed 17001. A further 12 trials exercised acknowledged-writer death, in-flight writer death, a missing disk during takeover and stalled Append on each of replica, EC_AW and EC_UAW. [SDK and cluster chaos](../../tests/chaos)

### Reproduction

Build the benchmark targets for each SDK variant. Pin the encoder to a free core. With the live cluster ready, use a distinct Blob name for each run. Repeat in alternating build order. A source build with `-DKYTE_ENABLE_ISAL=OFF` also exercises the portable implementation.

```sh
taskset -c "$CORE" "$BUILD/uaw_encode_bench" 4096 120
taskset -c "$CORE" "$BUILD/uaw_encode_bench" 65536 120
taskset -c "$CORE" "$BUILD/uaw_encode_bench" 524288 120
LD_LIBRARY_PATH="$SDK_BUILD" "$BUILD/blob_append_bench" "$ROOTSERVER" "$SMALL_BLOB_NAME" 4096 4
LD_LIBRARY_PATH="$SDK_BUILD" "$BUILD/blob_append_bench" "$ROOTSERVER" "$FULL_BLOB_NAME" 524288 32
```

The current redo format and the separate MIX and partial-parity proposals are described in the [UAW tail encoding discussion](../discussion/uaw-tail-encoding.md).

<a id="isa-l-encoder--redo-window-size-and-tail-recovery"></a>

### Redo window size and tail recovery

On November 27, 2026, an isolated Clang 16/libc++ build used the working encoder based on `d9baad1`. A temporary copy varied only the redo window limit. The driver issued 128 successive 4 KiB Appends from stripe offset zero on 8+3 UAW with 64 KiB fragments. After each encode it acknowledged the step and advanced the touched redo ends. The byte count sums every unit payload, including the 119-byte trailer on each redo record. Each ratio divides those bytes by the 512 KiB of application data.

| Window limit per redo source | Snapshots per stripe | Encoded bytes across all units | Write ratio | Largest observed live window | CPU time to fold that window |
|---:|---:|---:|---:|---:|---:|
| 131,191 B (two-fragment baseline) | 6 | 3,432,731 | 6.55× | 130,665 B | 272–273 µs |
| 262,263 B | 2 | 2,695,451 | 5.14× | 261,330 B | 542–544 µs |
| 524,407 B | 1 | 2,511,131 | 4.79× | 522,660 B | 1,083–1,085 µs |
| 539,520 B (layout-derived default) | 0 | 2,326,811 | 4.44× | 535,305 B | 1,106–1,112 µs |

For each limit the driver passed the longest observed window of redo ordinal zero through the production `UawTail::Parity` function. The recovered parity row matched a separate calculation over the logical input. On a Xeon Platinum 8582C the process ran on one pinned CPU with warm buffers. Each of three runs took the median of 25 batches of 16 folds. The table reports the range of those three medians, rounded to microseconds. RPCs, device I/O, additional sources and reconstruction of the user data are outside this measurement. [Window validation and parity fold](../../include/kyte/protocol/uaw_tail.h)

With the same layout, eight 64 KiB Appends produced 2,099,651 bytes (4.00×) under both limits. For that request geometry a delta and a snapshot both carry a full fragment. The 32.22% reduction for 4 KiB Appends therefore depends on the request lengths as well as their alignment.

<a id="uaw-append"></a>

## 67177e3 and d1963c0 · 4 KiB EC_UAW Append latency and stripe encoding

Measured on 2026-11-26.

On November 26, 2026 (UTC+8), the median synchronous 4 KiB Blob Append fell from 543 to 157 µs on a single-host 8+3 UAW cluster. The client waited for each Append receipt before sending the next request. The optimization reuses the acknowledged tail's SHA-256 state, computes the packet offset once per contiguous span when generating parity, and reserves space for the redo trailer in its final buffer.

The baseline SDK used revision `67177e3`. Its executable text matched the locally packaged baseline byte for byte. The optimized source was `d1963c0`. Both clients used the same underlying Chunk Client shared library, Linux 5.15.120, Clang 16, libc++, OpenSSL 3.0.18 and an Intel Xeon Platinum 8582C virtual machine with 32 available logical CPUs. Both benchmark drivers used `-O3` and the system allocator.

### Public SDK latency

One RS, two MS processes and 14 CS processes ran on loopback TCP with MySQL 8.4. The CS processes used separate SPDK AIO images on an ext4 test volume backed by a shared virtual block device. Each new Blob used 64 MiB physical Chunk capacity, a 512 KiB stripe, eight data units, three parity units and three redo units. Six paired runs alternated which SDK went first. Each run wrote four stripes of deterministic data and excluded the first stripe from timing. Closing, reopening and comparing all 2 MiB against the input succeeded for every Blob.

| SDK revision | Measured calls | Median | P95 | P99 | Mean |
|---|---:|---:|---:|---:|---:|
| `67177e3` | 2,304 | 543 µs | 1,592 µs | 3,749 µs | 681 µs |
| `d1963c0` | 2,304 | 157 µs | 751 µs | 1,465 µs | 252 µs |

Every pair showed a lower median. The optimized run medians ranged from 152 to 322 µs. These measurements cover a single writer at queue depth one. Peak throughput and physical NVMe latency require separate measurements. [Per-call offsets and durations, gzipped CSV](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-uaw-append/append.csv.gz)

### Isolated encoder

The encoder processed one untimed warm-up stripe and 36 measured stripes per sample, pinned to one logical CPU. Each row gives the median of seven alternating samples and the elapsed time to assemble one complete 512 KiB stripe. The timed loop includes tail bookkeeping, parity, SHA-256 and redo construction. CRC32C over all emitted protection buffers of the warm-up stripe matched between builds for each request size.

| Append size | Appends per stripe | Baseline | Optimized | Speedup |
|---|---:|---:|---:|---:|
| 4 KiB | 128 | 37.76 ms | 5.92 ms | 6.38× |
| 64 KiB | 8 | 15.83 ms | 5.71 ms | 2.77× |
| 512 KiB | 1 | 3.22 ms | 1.22 ms | 2.63× |

At 4 KiB, the first 127 appends publish a tail digest. Hashing every prefix processes 31.75 MiB per stripe. Extending the last acknowledged digest processes 508 KiB. Preparing a write leaves that acknowledged state available for a retry. The last append emits full-stripe parity and needs no tail digest.

In a five-sample isolation run, moving just the packet-offset calculation outside the innermost parity loop reduced the full-stripe case from 3.22 to 1.20 ms. The same change took the 4 KiB case to 29.12 ms. The rest of the small-Append gain includes incremental hashing and redo buffer construction. [Encoder timings and output checksums](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/benchmarks/results/2026-11-26-uaw-append/encoder.csv)

### Reproduction

Configure a Release build for the benchmark drivers with `KYTE_BUILD_BENCHMARKS=ON` and `KYTE_PROCESS_ALLOCATOR=system`. The public SDK driver takes the RS endpoint and a fresh Blob name. It checks all offsets and readback before writing the timing samples to stdout. The encoder driver takes the Append size in bytes and the number of stripes. For a baseline checkout, compile the same encoder driver against the old encoder and omit the single `encoder.Acknowledge(step)` call. [Public SDK driver](../../tests/benchmarks/blob_append_bench.cc) · [Encoder driver](../../tests/benchmarks/uaw_encode_bench.cc)

```sh
cmake --build build --target blob_append_bench uaw_encode_bench
build/blob_append_bench "$RS_ENDPOINT" "$NEW_BLOB_NAME" > append.csv
build/uaw_encode_bench 4096 36
build/uaw_encode_bench 65536 36
build/uaw_encode_bench 524288 36
```
