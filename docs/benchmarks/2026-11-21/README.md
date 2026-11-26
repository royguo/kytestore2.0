# Contention between background inspection and foreground 4 KiB I/O

From Beijing Time 2026-11-21 00:16:02 to 00:23:23, three revisions were measured on the same host in sequence. Each revision alternated between turning off and turning on background inspection within the same process. A set of warm-up tests and five sets of formal comparisons were conducted, with each run lasting 4 seconds.

## Environment and workload

Branch `feature/chunk-repair`. All three revised workspaces were in a clean state during measurement. The Release build enabled Photon and SPDK, with coverage and fault injection disabled. Intel Xeon Platinum 8582C, single NUMA, 32 vCPU. Kernel `Linux-5.15.120.bsk.3-amd64-x86_64-with-glibc2.36`. The service owner is bound to CPU 8, while clients are allowed to run on CPUs 10–15.

The storage medium is an ext4 virtual block device /dev/vdb located at /data00. SPDK AIO uses a separate 256 MiB image for each revision. During testing, the O_DIRECT flag of the image write FD is checked. 32 MiB Sealed Chunks are used as cold data. Two local TCP connections perform 4 KiB Read and Append operations on individual Chunks, with QD=1 for each operation. Read requests are checked individually, and the data that has been confirmed for this round is fully read back after timing. Append operations are confirmed when the IO is completed. The periodic chunk_meta_checkpoint is disabled, with metrics sampled every second, and RPC timeouts set to 5 seconds. The shared budget is 128 MiB/s, and the inspection configuration is to process up to 32 pages every 10 ms.

## Result

Each column represents the median of the respective metrics over five rounds. P99 is the single delay observed by the client, measured in ms. The total IOPS is the sum of the successful operations for two connections in the same round divided by the duration. Each revision only compares its own pair of switch results.

| Inspection settings and source | Total IOPS, off → on | Read P99, off → on | Append P99, off → on | Actual scans during foreground load |
|---|---:|---:|---:|---:|
| Only check queues and admission remaining [`77668dd4`](../../../tests/benchmarks/results/2026-11-21-repair-scrub/queue-headroom.json) | 2,847 → 3,074 (+8.0%) | 1.311 → 1.473 (+12.4%) | 1.332 → 1.478 (+11.0%) | 11.37 MiB/s |
| Add the current in-transit inspection [`f22d1741`](../../../tests/benchmarks/results/2026-11-21-repair-scrub/instant-idle.json) | 3,109 → 2,896 (-6.9%) | 1.325 → 1.474 (+11.2%) | 1.287 → 1.487 (+15.5%) | 9.53 MiB/s |
| Waiting for a complete idle period [`8d22d3e3`](../../../tests/benchmarks/results/2026-11-21-repair-scrub/quiet-interval.json) | 3,191 → 3,194 (+0.1%) | 1.281 → 1.361 (+6.2%) | 1.280 → 1.296 (+1.3%) | 0.00 MiB/s |

The final revision `8d22d3e38d27a246a11a0df970c24039b5061c4a` scanned **0 pages** during the five rounds of continuous load testing, freeing up **1,970 times**. After stopping the foreground load, another 5,824 pages were scanned within 2.001 seconds, resulting in a rate of **11.37 MiB/s**. The throughput includes data pages. Header and footer checks are charged separately. New requests may continue after the previous idle period, and already submitted IO requests will still occupy resources. The samples from these five rounds of testing are used for comparison, and no upper bound for end latency can be guaranteed for any specific device or load.

## Reproduction records

The final Release Server SHA-256 value is `2e59026313d8822b1f3c2b1d0e86c3dfbb73a084f630b4148b464028fdbd9155`. The Client dynamic library is `bb7dc986f4a3efb850641c2d257942a4f1e8b7b5b24fa813b2861cbba167249f`. The number of operations, actual time taken, P50, P99, maximum value, version, product fingerprint, and Beijing time can be verified in the original JSON format in the above table.

When the following command is executed, RELEASE points to the same submitted RELEASE build directory, DATA points to an independent temporary directory under /data00, and OUT points to a report directory that does not yet exist.

```sh
taskset -c 8-15 python3 tests/benchmarks/run.py chunkserver --mode scrub \
  --backend spdk-aio --build-dir "$RELEASE" --data-dir "$DATA" \
  --warmup 1 --trials 5 --output "$OUT"
```

[UT and dual-process Release acceptance tests](../../../tests/chaos/results/2026-11-21-repair-scrub/acceptance.json) · [Commands and product fingerprints from two rounds of SPDK AIO failure experiments](../../../tests/chaos/results/2026-11-21-repair-scrub/chaos-manifest.json)
