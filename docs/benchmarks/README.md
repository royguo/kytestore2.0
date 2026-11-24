# Benchmark archive

Browse results by the date of the run. Each entry identifies the workload and the storage path measured. Dates use Beijing time. Reports note any other time zone used in the raw logs.

| Date | Workload | Measured path |
|---|---|---|
| [2026-11-24](2026-11-24/metaserver-index-probe.md) | Proposed MetaServer index access paths | MySQL 8.4.13 InnoDB plans for name lookup and pagination, FTruncate, mapping, inventory, Trim and background work |
| [2026-11-23](2026-11-23/observability.md) | Optional tracing, idle metrics wakeups and periodic logs | Five before/after pairs on SPDK AIO with a fixed SDK, 4 KiB single-caller and 64 KiB four-caller IO |
| [2026-11-23](2026-11-23/README.md) | 64 KiB regression check after merging the engine abstraction and sharing recovery validation | Four SDK callers, SPDK AIO at IO depth four, alternating before/after builds on ext4/virtio |
| [2026-11-22](2026-11-22/chunk-io-engines.md) | Storage engine selection below ChunkFS | Independent SDK and CS, SPDK AIO, SPDK io_uring and Photon direct-file io_uring with readback and restart checks |
| [2026-11-22](2026-11-22/spdk-aio-64k.md) | Sustained 64 KiB Append and Read | SDK concurrency sweep over SPDK AIO and multi-GiB workloads against a separate production ChunkServer |
| [2026-11-22](2026-11-22/io-uring-submit-timing.md) | When io_uring submits a ChunkServer request | Same SDK and spdk blob, three submission strategies and direct measurement of queue wait |
| [2026-11-22](2026-11-22/io-uring-queue-depth.md) | High-concurrency AIO and io_uring | SDK to spdk blob through 64 connections, device limits 32/64, and Photon direct IO through QD256 |
| [2026-11-22](2026-11-22/file-spdk-aio-uring.md) | File versus spdk blob data IO and Photon io_uring | Matched preallocation, independent SDK and CS restart reads, kernel submission tracing and the SPDK uring flush check |
| [2026-11-22](2026-11-22/server-io.md) | Attribution of 4 KiB Append latency after spdk blob submission | Correlated Linux AIO, virtio and owner scheduling events, with completion notifications and IRQ affinity controls |
| [2026-11-22](2026-11-22/append-latency.md) | Single-flight 4 KiB Append with libstdc++ and libc++ | Independent SDK and server processes, per-request timing, native caller wakeups and a fio replay of the physical writes |
| [2026-11-22](2026-11-22/foreground-io.md) | Foreground latency, CPU flame graphs, cached tail copies and scrub interference | Alternating SDK-to-SPDK AIO comparisons, single-request traces and a separate production server with a healthy sweep |
| [2026-11-22](2026-11-22/rpc-tracing.md) | Per-request slow tracing enabled and disabled | Paired 4 KiB and 64 KiB SDK-to-SPDK AIO runs with latency, throughput and data submission counts |
| [2026-11-22](2026-11-22/append-instance.md) | 4 KiB and 64 KiB Append and Read with cached local instance UIDs | Chunk SDK over loopback to SPDK AIO, including RPC and data submission counts |
| [2026-11-22](2026-11-22/replica-repair.md) | Sealed page repair, whole replica replacement and EC reconstruction with recorded damage | Two SPDK AIO processes with a 128 MiB/s target budget and concurrent 4 KiB foreground Append during mirror replacement |
| [2026-11-21](2026-11-21/expected-offset.md) | Mandatory Append offsets and SDK/CS error handling | Five paired runs at 4 KiB and 1 MiB on the same stack, with latency, throughput and physical submissions |
| [2026-11-21](2026-11-21/README.md) | Background scrub versus foreground 4 KiB Read and Append | Five SPDK AIO on/off pairs per revision across three revisions, with busy-path yielding and idle scan rate |
| [2026-11-20](2026-11-20/README.md) | Large replica reads, page repair, 128 MiB replacement and EC(6,3) reconstruction | Two SPDK AIO processes over local TCP, with data checks, publication and foreground Read/Append tail latency |
| [2026-11-19](2026-11-19/README.md) | Local fio baseline, checkpoints versus foreground traffic, tail reuse, spdk blob allocation and restart scans | Direct I/O on /data00 ext4/virtio, SPDK AIO and isolated metadata benchmarks |
| [2026-11-18](2026-11-18/README.md) | Shared DMA, batch sizes, native flush regression and concurrent Create | Separate SDK to TCP to SPDK AIO and SPDK malloc runs |
| [2026-11-17](2026-11-17/README.md) | Client concurrency and aggregation, software/hardware CRC, queue metrics, metadata capacity and handle caching | Primarily SPDK malloc, plus the file backend, an in-memory index and CRC microbenchmarks |
| [2026-11-16](2026-11-16/README.md) | LocalKV, file RPC, concurrent reads on one Chunk, CRC and native AIO submit latency | In-memory index and O_DIRECT on overlayfs on a shared cloud host |

## Recording a run

Add a report under `YYYY-MM-DD/` and link it from the daily index and this page. Retests keep their own dates, versions and results. Link directly to the per-run CSVs, commands, logs and manifests. [Test runners](../../tests/README.md) · [Raw benchmark results](../../tests/benchmarks/results/) · [Raw experiment results](../../tests/experiments/results/)

| Record | Details |
|---|---|
| Time and purpose | Date, start and end times, time zone, question and comparison groups |
| Tested version | Branch, full Git SHA, working-tree changes, build type and relevant flags. For independent Client and Server builds, identify the binaries actually used by SHA-256. |
| Environment | CPU and affinity, kernel, filesystem, device, backend, direct I/O and synchronization policy. Identify file, SPDK AIO, SPDK malloc and passthrough runs. |
| Workload and method | API, read/write mix, I/O size, connection and Chunk counts, queue depth, preallocation, cache state, warm-up, repetitions, timing interval and validation |
| Results and reproduction | Units, individual samples and aggregation method, latency, throughput, resource use, errors, retries, commands and artifacts. Give the measured scale and assumptions for capacity estimates. |

Some early runs recorded only a date or binary fingerprint. Their entries indicate the available precision. Use comparable media, concurrency and write acknowledgment semantics when measuring single-disk software overhead.
