# SDK Chunk RPC scheduling

Sixteen handles reading neighboring 4 KiB regions on one physical Chunk reached 55.53 MiB/s with one connection, up from 10.69 MiB/s with the earlier FIFO. The same sixteen handles doing sparse reads reached 9.99 and 9.88 MiB/s respectively. Serial 4 KiB PRead on the three distributed layouts showed a higher median latency in this campaign.

## Revisions and environment

Both Release builds used Clang 16 and libc++, Linux 5.15.120, and a shared 32-vCPU Intel Xeon Platinum 8582C host. The production SDKs connected over loopback to one RS, two MS processes backed by MySQL 8.4.13, and 14 separate CS processes. Each CS used a private 256 MiB SPDK AIO image on the same ext4 virtual block device. The 14 logical disks share the host storage and CPU. Physical NVMe saturation, cross-machine RTT, and independent disk failure domains require a different setup.

The baseline was the working tree based on `b0c5d75b8826`, including the existing EC read planner and MultiPRead work. Its source manifest SHA-256 was `5a762624a2e4ff1a8637ac156ac834087474489f5c2f36e465e52604680b3e7b`. The candidate added the fair per-Chunk queue, physical read scatter, and public deadline and failure semantics. Both used the same benchmark source. All reported medians are from runs on November 27, 2026, Beijing time.

| Build | Public SDK library SHA-256 | Physical Client library SHA-256 |
|---|---|---|
| Earlier FIFO | `ddfba750a6fa242e5520755f5c8ce0e1cbb3d26a2b99dff1afb4b2b14ef30009` | `ce6f013c3145e9f61d684433ca533b41715a9843de99ae9e38ad857b41c83b95` |
| Per-Chunk queue | `38a3bfe1e3676220060bfa7b72524ec887d076a98872ad9d2309db214c8f628f` | `a310c65034bbbfcf8bd19624832ba1f56cbd32603943049cf90f175453e639f3` |

## Queue cost

The single-owner simulation cycles through 1, 64 and 1,024 queued requests, with 1, 64 and 1,024 addressable Chunks. Each of 18 workloads processes a million operations. Its mixed distribution includes a hot Chunk, sparse peers, writes and one expiration per 29 admissions. The measured cost was 12.7–69.6 ns per operation including admission and selection. On one Chunk at depth 64, one million adjacent reads used 62,500 dispatches. The single-owner cost excludes locking and scheduling waits. [Single-owner results](queue-simulation.csv)

A separate test puts 1, 8 or 16 native producers behind the same mutex and bounded queue as a single consumer. Each configuration completes 100,000 mixed requests. With 8–16 producers, throughput ranged from 194,000 to 243,000 operations/s. At depth 64 the P99 from admission to removal was 2.36–2.86 ms. At depth 1,024 it was 13.28–16.94 ms. Waiting to gain admission and network or storage time are excluded from those latency percentiles. [Concurrent results](queue-contention.csv) · [Simulation source](../../../tests/benchmarks/chunk_rpc_queue_bench.cc)

## Live disk reads

Five alternating old/new pairs reused the same Blob names and contents. Each handle read 256 verified 4 KiB ranges per pattern. The neighboring pattern interleaves the handles' positions, allowing one scatter RPC when requests meet in the disk queue. The random pattern uses a deterministic stride. Throughput and P99 below are medians of the five process results.

| Handles | Pattern | Earlier MiB/s | New, one stream MiB/s | New, two streams MiB/s | Earlier / new one-stream P99, µs |
|---:|---|---:|---:|---:|---:|
| 1 | Neighboring | 9.05 | 9.09 | 11.52 | 1,135 / 1,123 |
| 1 | Sparse | 8.00 | 8.06 | 8.69 | 1,270 / 1,229 |
| 16 | Neighboring | 10.69 | 55.53 | 48.36 | 8,803 / 2,229 |
| 16 | Sparse | 9.88 | 9.99 | 12.92 | 9,240 / 9,002 |

The second stream improved sparse throughput at depth 16 and reduced the gain from merging consecutive reads. One stream remains the default. [Disk workload](../../../tests/benchmarks/sdk_disk_read_bench.cc)

## Distributed PRead and Append

Every layout reader warmed its connections with 48 one-MiB reads. Each of five inner repetitions then read 256 four-KiB ranges and 64 one-MiB ranges, checking the bytes. The table uses the median inner percentile for each process, followed by the median over the five process pairs. The Append workload used one UAW 8+3 writer, four 512 KiB stripes, and 4 KiB serial appends. It excluded the first stripe from timing and reopened the Blob to verify all bytes.

| Layout and operation | Earlier P50, µs | New P50, µs | Earlier P99, µs | New P99, µs |
|---|---:|---:|---:|---:|
| Replica 3, 4 KiB PRead | 271 | 326 | 1,044 | 1,058 |
| EC_AW 8+3, 4 KiB PRead | 274 | 309 | 1,051 | 1,065 |
| EC_UAW 8+3, 4 KiB PRead | 252 | 285 | 920 | 1,013 |
| Replica 3, 1 MiB PRead | 4,320 | 4,214 | 7,794 | 7,655 |
| EC_AW 8+3, 1 MiB PRead | 6,424 | 6,330 | 9,212 | 9,928 |
| EC_UAW 8+3, 1 MiB PRead | 6,486 | 6,271 | 10,417 | 10,373 |
| EC_UAW 8+3, 4 KiB Append | 814 | 738 | 2,381 | 2,519 |

Serial 4 KiB read P50 increased by 12.5–20.6% across the three layouts. EC_AW 1 MiB read P99 and UAW 4 KiB Append P99 also increased. Round-to-round variation was substantial, particularly for the three-copy reader. These samples establish a gain for coalescible reads and leave the cause of the serial latency changes open. An earlier exploratory run overlapped other disk-heavy tests and included a timeout in each build. The five repeated process pairs above ran separately from the unit and chaos campaigns, and all 55 invocations completed. [Read workload](../../../tests/benchmarks/blob_read_bench.cc) · [Append workload](../../../tests/benchmarks/blob_append_bench.cc)

## Concurrent reads and asynchronous writes

A separate five-pair run used a fresh cluster of the same configuration. A single-copy writer published 256 complete physical payload pages through Sync so its current physical Chunk could continue accepting Appends. Four read handles issued 1,024 verified 4 KiB reads from that prefix while the writer submitted 256 successive 4 KiB Appends in batches of eight. Both SDKs used one physical stream. The driver checked each callback offset, closed the writer and verified the full prefix and all appended bytes through a newly opened reader. All ten processes completed.

| Operation | Earlier / new P50, µs | Earlier / new P99, µs | Earlier / new MiB/s |
|---|---:|---:|---:|
| PRead, four handles | 869 / 577 | 1,998 / 1,647 | 16.45 / 23.84 |
| AppendAsync, depth eight | 1,369 / 747 | 2,005 / 1,464 | 4.11 / 5.96 |

Both bandwidth figures use the wall time until the readers and the writer finished. Their sum is the achieved mixed throughput. Write latency runs from submission to callback. Read latency includes verification against the expected bytes.

## Reproduction

Build both client variants in Release with libc++, plus `chunk_rpc_queue_bench`, `sdk_disk_read_bench`, `blob_read_bench` and `blob_append_bench`. Build the disk benchmark source from this revision against the headers of each variant. Point the driver at a disposable cluster with enough distinct nodes for UAW 8+3 and use a fresh prefix per campaign. The driver alternates execution order and records failed processes.

```sh
"$CANDIDATE/chunk_rpc_queue_bench"
"$CANDIDATE/chunk_rpc_queue_bench" --concurrent
python3 tests/benchmarks/sdk_rpc_compare.py --rs "$RS_ENDPOINT" --baseline "$BASELINE" \
  --candidate "$CANDIDATE" --prefix "$RUN_ID" --rounds 5 --output "$RESULT_DIR"
```

Per-process summaries and exit status are retained without host paths or transient network addresses. [Per-run measurements](sdk-rpc-rounds.csv) · [Run manifest](sdk-rpc-runs.csv) · [Comparison driver](../../../tests/benchmarks/sdk_rpc_compare.py)

The accompanying correctness runs passed all 71 unit cases and both installed C/C++ consumers. Three SDK chaos seeds (2711–2713) each exercised 34 trials, including withheld, late and explicitly rejected Append receipts. A separate real-process campaign used base seed 4119 and three freshly bootstrapped seven-disk clusters. Each of the 13 cluster faults ran on each of Replica, EC_AW and EC_UAW, followed by reopening prior Blobs to verify their contents. Fault scenarios that deliberately pause services use explicit test deadlines. [SDK receipt cases](../../../tests/chaos/sdk_chaos.cc) · [Cluster campaign](../../../tests/chaos/cluster_chaos.py)
