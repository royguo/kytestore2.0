# Foreground I/O with mandatory Append offsets and authoritative sealing

2026-11-21, Beijing time. The baseline is a Release that was independently exported and rebuilt from `c32eb6d`. The candidate is the current workspace on the same baseline. Both sides have disabled fault injection and coverage testing. The same set of Photon, SPDK, and jemalloc are used. In each round, an independent SPDK blobstore AIO image is created in `/data00/tmp`. The benchmark verification activity image uses O_DIRECT for descriptors.

The execution chain is C++ SDK → C ABI → ClientCore → native TCP → ChunkServer → spdk blob. In the `chunks` mode, each of the 4 producers writes one Chunk, with 2 Client connections. The aggregate limit is 64, and the process is bound to cores 0–7. Each round has 4 KiB, resulting in 1,536 Append operations and 1,536 byte-by-byte verification Read operations. For 1 MiB, there are 96 operations per round. Each size is preheated once, followed by five groups of operations in alternating order. The median values for each round are shown in the table. The device submission count is the SPDK count during the benchmark collection window. The lifecycle is implemented using benchmark memory, and the synchronization time for Seal operations is not measured in the table.

| Request | Baseline / candidate (MiB/s) | Baseline / candidate P50 (µs) | Baseline / candidate P99 (µs) | Submissions per run, baseline / candidate |
|---|---:|---:|---:|---:|
| 4 KiB Append | 11.68 / 11.79 | 1,294.32 / 1,268.66 | 2,115.01 / 2,170.69 | 1536 / 1536 |
| 4 KiB Read | 16.78 / 17.32 | 853.11 / 835.56 | 1,696.32 / 1,651.38 | 1536 / 1536 |
| 1 MiB Append | 188.07 / 188.59 | 22,328.50 / 22,319.40 | 23,369.20 / 23,774.80 | 480 / 480 |
| 1 MiB Read | 178.72 / 178.78 | 22,363.20 / 22,325.90 | 23,613.30 / 25,121.60 | 480 / 480 |

4 KiB Append: The throughput increased by 0.9%, and the p99 time decreased by approximately 56 µs. 1 MiB Append: The throughput increased by 0.3%. The number of normal write submissions for both sizes was the same. The p99 time for 1 MiB Read increased from 23.61 ms to 25.12 ms, with only 96 read samples per round. This recording is an end-to-end observation, and there is not enough data to attribute the difference in endlag to a single module.[Five sets of raw data](expected-offset-samples.csv)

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
