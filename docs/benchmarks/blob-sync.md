# Blob Sync and the next Append

Visibility barriers, CS flushes, MS decisions and synchronized partial pages. Each entry identifies the tested revision or the available binary fingerprint.

| Tested version | Measurement | Run date (local) |
|---|---|---|
| Range-publication branch on `7947c09` | [MS publication and range reclamation](#range-publication) | 2026-12-01 |
| d9baad1 working tree, SDK and service hashes below | [Healthy Blob Sync and the following Append](#blob-sync) | 2026-11-28 |

<a id="range-publication"></a>

## SDK visibility and range publication

On 2026-12-01, the public SDK benchmark compared `7947c09` with its range-publication changes on `perf/ms-pull-seal`.
The four independent runs used parent, branch, branch, parent order. Each used one serial SDK, one RS, two MS
processes, PostgreSQL 15.19 on tmpfs with synchronous commit, and four 512 MiB SPDK AIO disk images on one local
virtual block device. Each service and library came from the matching revision. The C++ caller was identical. The
Linux build used Clang and libc++ in Release mode with fault instrumentation compiled in and no injected faults.
The processes inherited a 12-CPU affinity mask. Other tests on the host shared the underlying block device.

Each run created 18 independent three-replica Blobs. Four 8 KiB Appends in separate Groups produced the initial
data. The fourth writer called Sync and remained open. A front cut released the oldest Group. An owner tail cut
retained one byte of the boundary Group and discarded the active Group. A new writer appended at the cut, closed,
and an additional tail cut removed the final two Groups. Every sample checked all remaining bytes, EOF and the
replacement Append offset. The first Blob in each process is excluded from the pooled percentiles. P95 uses the
nearest rank. Timings include background activity and exclude setup and readback.

| Foreground SDK call | Calls per variant | Parent P50 / P95, ms | Branch P50 / P95, ms |
|---|---:|---:|---:|
| Sync | 34 | 1.74 / 4.86 | 1.72 / 2.84 |
| Close | 102 | 2.41 / 4.55 | 2.23 / 5.77 |
| FTruncate | 34 | 2.37 / 4.90 | 1.68 / 3.39 |
| Truncate, local writer | 34 | 4,101.11 / 6,105.79 | 2.81 / 4.89 |
| Truncate, closed Blob | 34 | 3.41 / 5.46 | 1.77 / 2.60 |

The old owner cut went through distributed fencing with a four-second session lease. The new owner surrendered
unchanged write receipts in the cut transaction. The large difference depends on that workload and lease setting.
Close P95 was higher in this sample. These runs measure serial control latency. Saturated SDK bandwidth and
persistent-media PostgreSQL throughput require different workloads.

```sh
cmake --build "$BUILD" --target blob_resize_bench
"$BUILD/blob_resize_bench" "$RS_HOST_PORT" "$NEW_NAME_PREFIX" 18
```

[Per-call samples](samples/blob-sync/range-publication.csv) · [Public benchmark](../../tests/benchmarks/blob_resize_bench.cc) · [Range contract](../publish/metaserver.md#range-publication-and-physical-reclamation)

<a id="blob-sync"></a>

## d9baad1 working tree, SDK and service hashes below · Healthy Blob Sync and the following Append

Measured on 2026-11-28.

On November 28, 2026, a public 4 KiB Append followed by Sync on a fresh 8+3 EC_UAW group sent 14 CS barriers.
Repeating Sync at the same EOF sent zero CS requests. The next 4 KiB Append created 14 Chunks before writing.
The counters and application timings below cover two independent runs with the current implementation.

| Public operation | Calls | Pooled P50 | Completed CS requests per call | New MS Sync decisions per call in run 2 |
|---|---:|---:|---|---:|
| First 4 KiB Append | 16 | 0.997 ms | 4 Append | 0 |
| First Sync at 4 KiB | 16 | 4.324 ms | 14 Sync | 1 |
| Repeat Sync at 4 KiB | 64 | 3.760 ms | 0 | 1 |
| Next 4 KiB Append after Sync | 16 | 25.790 ms | 14 Create and 4 Append | 0 |
| Following 4 KiB Append without an intervening Sync | 16 | 0.699 ms | 4 Append | 0 |
| Sync at 12 KiB | 16 | 4.318 ms | 14 Sync | 1 |

The SDK calls SyncChunk on every slot of a nonempty active group. At 4 KiB, only D0 and the three redo Chunks
have bytes to flush. Each CS checks its UID and exact EOF, synchronizes spdk blob metadata and submits a device
flush. Once the CS calls finish, MS commits the durable logical end. At an unchanged, already certified EOF,
the SDK skips the CS calls and sends another SyncWriter mutation. In run 2, MySQL recorded 32 new Sync decisions
for 32 such repeats. [SDK Sync](../../src/sdk/blob_io.cc) · [MS decision](../../src/metaserver/lifecycle.cc) · [CS barrier](../../src/chunkserver/spdk_chunk.cc)

A physical data page holds 4,082 user bytes. The SDK protects a synchronized partial page by rotating the group
on the next nonempty Append. This prevents a torn update of that page from damaging already synchronized bytes.
The timed post-Sync Append included preparation, physical creation, activation and its own writes. The experiment
measured the whole API call. It did not isolate the latency of each step. [Page format](../../include/kytestore/protocol/chunk_pages.h) · [Group rotation](../../src/sdk/blob_io.cc)

### Reproduction and evidence

Both runs used a Clang 16/libc++ Release working tree based on `d9baad1e8351`. Shared SDK SHA-256 was
`3f53c3d4a9d2ea6f7c5aaf5a9b0cc0d72225ddb30c338382048bdf301e435dc0`. Each run provisioned MySQL 8.4,
one RS, two MS processes and 14 CS processes over loopback on one 32-vCPU Xeon Platinum 8582C guest. Each CS
used a private 256 MiB SPDK AIO image on the same ext4 virtual drive. Timing describes this healthy guest.

1. Start a fresh cluster with the real-process fixture and default Chunk size. Allow the MS placement view to
   discover all 14 disks. An initial setup attempt stopped during Open when MS still saw ten disks, before timing.
2. Create eight 4 MiB Blobs with 512 KiB stripes and 64 KiB fragments. Open a writer and a reader for every Blob
   before the first Append. Use independent writer and reader SDK instances with 3 s read and write deadlines.
3. At queue depth one, run each table row across the eight handles. Repeat unchanged Sync four times per handle.
   After the first and last Sync, use the already-open reader to fetch and verify all newly published bytes. Both
   independently initialized runs returned the exact data. Check the start and length of every Append receipt and
   every Sync end. Close all handles after the final read.
4. Collect published CS OpenMetrics counter deltas outside the timed intervals. Count completed Sync, Create,
   Append and Read requests. In run 2, also count committed SyncWriter operation records in the private MS
   database at phase boundaries. Compute P50 across individual public calls in both runs. No optimized variant or
   physical SSD power-loss trial was run. [Cluster fixture](../../tests/chaos/cluster_chaos.py) · [Counter sampling](../../tests/experiments/uaw_read_amplification.py)

Archive SHA-256 is `ac5a5359d3822916b165cf95128e8da52b720c7efe7f8a6c919a0ec5259a0ab5`. The archive contains
per-call microseconds and per-phase counter deltas for each cluster. [Raw samples](samples/blob-sync/blob-sync-samples.zip)
