# SPDK AIO after the ChunkServer code review

The 64 KiB comparison ran on November 23, 2026, from 00:25:59 to 00:27:14 Beijing time. The baseline was `a2a8782`, whose source tree matches merge `7560f4a`. The reviewed server was `34911ba` on main. The following commit `7acd6d1` updated the chaos fixture. Both servers used Clang 16.0.6, libc++, Release flags and the default SPDK AIO engine. [Versions and binary hashes](../../../tests/benchmarks/results/2026-11-23-main-aio/run.json)

| Operation | Baseline MiB/s | Reviewed MiB/s | Baseline p50 / p99 (µs) | Reviewed p50 / p99 (µs) |
|---|---:|---:|---:|---:|
| Append | 170.25 | 170.67 | 1,391 / 2,701 | 1,372 / 2,738 |
| Read | 166.66 | 167.81 | 1,408 / 2,711 | 1,418 / 2,719 |

Each number is the median of four runs per build after one warm-up. Build order alternated. Across the measured runs, Append throughput ranges overlapped at 170.43–170.70 MiB/s and Read ranges overlapped at 166.10–168.54 MiB/s. The small movements in throughput and p99 give no evidence of a material change for this workload. Every measured phase completed 8,192 RPCs and 8,192 spdk blob data submissions, with zero IO errors, Busy retries and recorded staging-copy bytes. Every Read matched its submitted payload. [Per-run timings and counters](../../../tests/benchmarks/results/2026-11-23-main-aio/trials.csv)

The benchmark exercised a loopback SDK and RPC server in one process. Four callers used four independent Chunks, four channels, a batch size of one and IO depth four, pinned to CPUs 8–15. Each measured phase transferred 512 MiB of user data through a fresh direct-IO image on `/data00` (ext4, virtio `/dev/vdb`). The benchmark uses its own lifecycle fixture and samples one request in 64. Separate-process throughput and the sustained concurrency sweep have separate measurements. [Raw commands, logs and stage counters](../../../tests/benchmarks/results/2026-11-23-main-aio/observations.tar.xz) · [Separate-process and concurrency measurements](../2026-11-22/spdk-aio-64k.md)
