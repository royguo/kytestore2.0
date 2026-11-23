# November 22, 2026

| Measurement | Scope |
|---|---|
| [ChunkFS engine comparison](chunk-io-engines.md) | Three standalone storage paths, six balanced SDK workload rounds and a sustained 4 KiB CPU and throughput comparison |
| [Sustained 64 KiB Append and Read](spdk-aio-64k.md) | SPDK AIO from 1 to 64 SDK callers, byte amplification, tail latency and a separate production process |
| [SPDK io_uring submission timing](io-uring-submit-timing.md) | Matched SDK baseline, poll-time versus immediate submission and measured time before kernel submission |
| [High-concurrency AIO and io_uring](io-uring-queue-depth.md) | SDK throughput and tail latency through 64 connections, device depth 32/64, and direct IO through QD256 |
| [File, SPDK AIO and io_uring](file-spdk-aio-uring.md) | Matched SDK throughput, standalone restart reads, actual kernel IO engines and the uring flush check |
| [Server IO latency](server-io.md) | SPDK submission, guest block completion, owner scheduling and IRQ placement |
| [Single-flight Append latency](append-latency.md) | SDK and server timing on Clang/libc++ and GCC/libstdc++ |
| [Foreground IO](foreground-io.md) | CPU profiles, completion polling and background scrub |
| [RPC tracing](rpc-tracing.md) | Sampling and per-request trace overhead |
| [Append instance](append-instance.md) | Cached Chunk instance IDs in the read/write path |
| [Replica repair](replica-repair.md) | Repair bandwidth and foreground latency |
