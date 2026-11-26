# Sustained throughput of 64 KiB Append and Read

On 2026-11-22 (Beijing time), the production storage path was SDK → local TCP → ChunkServer → spdk blob → SPDK AIO. With the default limit of 32 outstanding device requests, 4 concurrent calls sustained 171.1 MiB/s writes and 167.7 MiB/s reads. These were 98.0% and 99.1% of the respective peaks in this concurrency sweep. Throughput counts user bytes successfully transferred by the SDK. [Results by run](../../../tests/benchmarks/results/2026-11-22-aio-64k/trials.csv)

## Concurrency and tail latency

23:09:18 to 23:14:49. Preheat once under each condition, then perform five rounds of testing. The median values for each item are calculated based on five rounds of data. The P99 values are calculated for each individual call using the SDK. Each thread uses a separate Chunk, with at most one ongoing call per thread. All threads share the same SDK. The number of connections is equal to the number of threads. In each round, data is first appended, then read back in order. Within the same Chunk, data is read in ascending order of offset. Multiple threads can operate concurrently on different Chunks. [Concurrent scanning drive](../../../tests/benchmarks/results/2026-11-22-aio-64k/sweep.py)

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

When fixing 64 SDK calls, the maximum in-transit capacity of the device increased from 32 to 64, and the observed peak value also increased from 32 to 64. The write throughput only increased by 0.1 MiB/s, while the read throughput decreased slightly. Previously, with 32 concurrent processes, a 64 MiB short test recorded a write throughput of 204.7 MiB/s. This time, with the same number of concurrent processes, the write throughput increased to 512 MiB/s, and the write throughput was 172.5 MiB/s. Capacity planning is more suitable for using stable values under long-term loads. [Previous short loads](io-uring-submit-timing.md) · [This round of data per batch](../../../tests/benchmarks/results/2026-11-22-aio-64k/trials.csv)

## Bytes written and validation

At concurrency 32, each run issued 8,192 Appends and wrote 512 MiB of user data. The spdk blob received 545.75 MiB in one data submission per Append, for 1.066× byte amplification. SDK throughput of 172.5 MiB/s for writes and 168.8 MiB/s for reads corresponds to about 183.9 and 179.9 MiB/s at the spdk blob. Earlier direct Photon file I/O on the same mount measured 181.4 MiB/s writes and 179.8 MiB/s reads at 68 KiB with Linux AIO and QD32. The SDK and file API count concurrency at different layers. [Bytes by run](../../../tests/benchmarks/results/2026-11-22-aio-64k/trials.csv) · [Direct I/O baseline at a similar size](io-uring-queue-depth.md#direct-file-io-with-photon)

Concurrent scanning uses the same process's SDK and server. Data is transmitted through real TCP, RPC verification, page verification, and spdk blob. The lifecycle journal is implemented using memory testing. Each condition uses newly created and pre-allocated images and Chunks. Operations such as creation, formatting, and closing are performed outside of timing constraints. In the formal round, each condition transmits 128 MiB (1 concurrency), 256 MiB (2 concurrency), or 512 MiB (4 to 64 concurrency) per round. The order of conditions is randomized in each round. The formal round completes 276,480 appends and an equal number of reads. Subsequent read-back comparisons are successful. Both operations involve one RPC per transaction and one data submission. The recorded Busy retries, IO errors, and staging copy bytes are all zero. [Benchmark implementation](../../../tests/benchmarks/chunkserver_bench.cc) · [Complete commands and logs](../../../tests/benchmarks/results/2026-11-22-aio-64k/observations.tar.xz)

## Retest in independent processes

The official ChunkServer executable file, a real journal, and chunk meta checkpoints with a 60-second cycle are used. The SDK and CS operate in two separate processes. By default, a 1 GiB process budget allows for 18 connections, with a maximum of 32 devices. Each chunk is pre-allocated 128 MiB, and each calling thread can continuously append 2,048 entries, then read back each byte. Three rounds of testing were conducted with 8/16 concurrency, followed by three rounds of independent testing. Three more rounds were conducted with 4/18 concurrency. The median values from the first group of three rounds for 8/16 concurrency, and from the boundary group for 4/18 concurrency, were used. With 18 concurrent processes, 2.25 GiB of data was transferred per round and per stage.[First group](../../../tests/benchmarks/results/2026-11-22-aio-64k/production-trials.csv) · [Duplicate groups](../../../tests/benchmarks/results/2026-11-22-aio-64k/repeat-trials.csv) · [Boundary Group](../../../tests/benchmarks/results/2026-11-22-aio-64k/boundary-trials.csv)

| SDK concurrency | Append MiB/s | Read MiB/s | Append P99 ms | Read P99 ms |
|---:|---:|---:|---:|---:|
| 4 | 167.6 | 166.5 | 2.77 | 2.78 |
| 8 | 168.3 | 166.4 | 6.18 | 5.83 |
| 16 | 168.3 | 166.7 | 11.62 | 11.46 |
| 18 | 168.2 | 166.8 | 13.11 | 12.82 |

Three groups wrote and read back a total of 26.25 GiB of official samples. The driver verified the local instances of each append operation, assigned the starting point, and returned EOF. It also checked the length and content of each read operation. There were no business errors on the server side, transmission errors, RPC CRC failures, or connection rejection counts. The first formatting of the test image took longer than the read and write timing. The log showed a prompt indicating a wait for formatting metadata callbacks. [Independent SDK Driver](../../../tests/benchmarks/results/2026-11-22-aio-64k/sdk_load.cc) · [Server-side Logs](../../../tests/benchmarks/results/2026-11-22-aio-64k/observations.tar.xz)

## Environment and reproduction

Local main baseline bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63 has been modified in the working area. Clang 16.0.6, libc++, Release, jemalloc, and SPDK v25.09 are used. The KVM 32 vCPU system runs on Linux 5.15.120. /data00 is an ext4 file system mounted on virtio-blk /dev/vdb. O_DIRECT is enabled for all actual data files. The disk is managed by CPU 8, while the SDK processes are allocated to CPUs 9–15. Auxiliary threads for independent services are running on CPUs 16–17. Read and write operations were measured in stages. Mixed workloads, power failure persistence, and direct NVMe access were not tested. All measurements were taken between 23:09 and 23:25 Beijing Time.[Run List and Binary Fingerprint](../../../tests/benchmarks/results/2026-11-22-aio-64k/run.json)

Use Release builds with SPDK enabled in the root directory of the repository. The following parameters are used: BUILD is the BUILD directory, OUT is the existing private output directory, and SCRATCH is the temporary data disk directory. You can customize the installation location of libc++ by referring to the CMake compilation and linking parameters in the list.

```sh
REC=tests/benchmarks/results/2026-11-22-aio-64k
python3 "$REC/sweep.py" "$BUILD/chunkserver_bench" "$OUT/sweep" --scratch "$SCRATCH"
clang++-16 -std=c++20 -stdlib=libc++ -O2 -pthread -Iinclude "$REC/sdk_load.cc" \
    -L"$BUILD" -Wl,-rpath,"$BUILD" -lkytestore_client -o "$OUT/sdk-load"
python3 "$REC/standalone.py" "$BUILD/kytestore_chunkserver" "$OUT/sdk-load" "$OUT/regular" --scratch "$SCRATCH"
python3 "$REC/standalone.py" "$BUILD/kytestore_chunkserver" "$OUT/sdk-load" "$OUT/boundary" --boundary --scratch "$SCRATCH"
```
