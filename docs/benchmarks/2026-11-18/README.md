# 2026-11-18 · Shared DMA buffers and SPDK AIO

The shared DMA has been tested in an A/B configuration on both memory devices and actual storage volumes. The timing window for the AIO group is from **00:52:33–00:56:20** Beijing time. The old version is `96dd806528ced36626627042e2caf1ccb7f7a4be`, while the DMA version is `a9b0542474ff4ecb4dfb76f05d2d710c0e84fa59`. Both versions use the same AIO benchmark entry. Actual tests were conducted using the C++ SDK, Client C ABI, TCP loopback, ChunkFS, SPDK AIO, and `/data00` ext4. The block device seen by the guest is virtio `/dev/vdb`. All 132 runs checked the O_DIRECT flag of the image fd. [Times and commands for each run](../../../tests/benchmarks/results/2026-11-18-aio/comparison/manifest.json) · [Source code, binary, and Client library fingerprints](../../../tests/benchmarks/results/2026-11-18-aio/provenance.json)

The following table shows the median throughput for each round of preheating and five rounds of formal measurements, in MiB/s. The arrow indicates the transition from baseline to DMA version. There were 11 scenarios for AIO, with 110 formal runs, and a total of 25 GiB of logical data was read and written.

| Storage medium and scenario | Append | Read | Detailed results |
|---|---:|---:|---|
| SPDK AIO, 4 KiB / 8 channel / 8 Chunk | 40.35 → 39.95 | 44.00 → 46.03 | [Results by I/O size](../../../tests/benchmarks/results/2026-11-18-aio/README.md) |
| SPDK AIO, 16 MiB / 2 channel / 2 Chunk | 216.90 → 224.78 | 178.74 → 178.50 | [Stage timing, copied bytes and admission limits](../../../tests/benchmarks/results/2026-11-18-aio/README.md) |
| SPDK malloc, 16 MiB / 2 channel / 2 Chunk | 1,101.3 → 1,889.2 | 1,052.7 → 1,256.7 | [Memory-backend report](../../../tests/benchmarks/results/2026-11-18-dma/README.md) · [Artifact inventory](../../../tests/benchmarks/results/2026-11-18-dma/final/manifest.json) |

malloc uses the same old commit and the working tree with DMA modifications. The single-stage capacity is 256 MiB. The memory path efficiency of this approach is significantly higher than that of AIO. In AIO, the amount of Append user-land page replication, which is 64 KiB per 8 channels, decreased from 79.906 MiB to 9.928 MiB. The throughput in the same scenario decreased from 443.48 MiB/s to 435.41 MiB/s. The number of bytes copied alone is not sufficient to determine the throughput of the device link.[Copy counts and throughput](../../../tests/benchmarks/results/2026-11-18-aio/README.md)

## Other experiments that day

The following groups of modifications using `main@9b64a11bd64728d18d545a1071ff3d5257b6014b` and their respective working directories all have independent Release product fingerprints.

| Scenario | Method and results | Evidence |
|---|---|---|
| Batch size for large requests | Single channel, single chunk, 1 MiB, 1 round of preheating, 3 rounds of comparison. After 64 → 256 pages per batch, the number of submissions per request is reduced from 5 → 2 times. Append performance is 202.23 → 210.49 MiB/s, and Read performance is 179.09 → 178.96 MiB/s. | [SDK and SPDK AIO Layered Data](../../../tests/experiments/results/2026-11-18-single-node-bottlenecks.json) |
| Native Flush vs. Modified Conventional Read/Write | New image on the same disk, 4 SDK threads/channels/Chunks. Conduct 5 pairs of interleaved tests based on size. Read of 4 KiB extended to 16,384 tests per round, followed by 7 pairs of tests. Throughput improved from 27.22 to 26.21 MiB/s, with P99 reduced from 1,222 to 1,240 µs. | [Revision and method](../../../tests/chaos/results/2026-11-18-native-flush/README.md) · [Per-run CSVs for seven paired runs](../../../tests/chaos/results/2026-11-18-native-flush/throughput-4k-long.csv) |
| Concurrent Creation of Thin Allocation spdk blobs | 64 connections create 768 objects in the new AIO image. There are three rounds of modifications before and after, and each ID is checked after restarting. The median number of persistent Create operations is 495.67 → 492.93 per second. | [Revision, scale and results by run](../../../tests/chaos/results/2026-11-18-blob-concurrency/summary.json) |

On the same day, the physical I/O patterns of historical overwrite operations were also preserved, which helps to restore the experimental conditions at that time. [In-place spdk blob writes](../../../tests/experiments/results/2026-11-18-blob-overwrite.json) · [4 KiB aligned writes](../../../tests/experiments/results/2026-11-18-aligned-pwrite.json) · [Byte-granularity overwrites](../../../tests/experiments/results/2026-11-18-byte-pwrite.json)
