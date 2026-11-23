# 2026-11-18 · 共享 DMA 与 SPDK AIO

共享 DMA 分别在内存设备和实际存储挂载上做过 A/B。AIO 组的计时窗口为北京时间 **00:52:33–00:56:20**。旧版为 `96dd806528ced36626627042e2caf1ccb7f7a4be`，DMA 版为 `a9b0542474ff4ecb4dfb76f05d2d710c0e84fa59`，两者各加同一 AIO 基准入口。实测走 C++ SDK、Client C ABI、TCP loopback、ChunkFS、SPDK AIO 和 `/data00` ext4。来宾看到的块设备为 virtio `/dev/vdb`，132 场运行都检查了镜像 fd 的 O_DIRECT 标志。[时间与逐次命令](../../../tests/benchmarks/results/2026-11-18-aio/comparison/manifest.json) · [源码、二进制和 Client 库指纹](../../../tests/benchmarks/results/2026-11-18-aio/provenance.json)

下表为每组一轮预热、五轮正式测量的吞吐中位数，单位 MiB/s。箭头表示基线 → DMA 版。AIO 共 11 个场景、110 场正式运行，读写累计校验了 25 GiB 的逻辑数据。

| 介质与场景 | Append | Read | 详细结果 |
|---|---:|---:|---|
| SPDK AIO，4 KiB / 8 channel / 8 Chunk | 40.35 → 39.95 | 44.00 → 46.03 | [逐尺寸结果](../../../tests/benchmarks/results/2026-11-18-aio/README.md) |
| SPDK AIO，16 MiB / 2 channel / 2 Chunk | 216.90 → 224.78 | 178.74 → 178.50 | [分层时间、复制量与限流](../../../tests/benchmarks/results/2026-11-18-aio/README.md) |
| SPDK malloc，16 MiB / 2 channel / 2 Chunk | 1,101.3 → 1,889.2 | 1,052.7 → 1,256.7 | [内存后端报告](../../../tests/benchmarks/results/2026-11-18-dma/README.md) · [产物清单](../../../tests/benchmarks/results/2026-11-18-dma/final/manifest.json) |

malloc 对照使用同一旧提交及其加 DMA 修改的工作树，单阶段 256 MiB。该组测得的内存路径收益明显大于 AIO。在 AIO 上，64 KiB、8 channel 的 Append 用户态页复制量从 79.906 降为 9.928 MiB，同场景吞吐从 443.48 变为 435.41 MiB/s。单靠复制字节数不足以推断设备链路吞吐。[复制计数与吞吐](../../../tests/benchmarks/results/2026-11-18-aio/README.md)

## 当日其他实验

下面几组使用 `main@9b64a11bd64728d18d545a1071ff3d5257b6014b` 及各自的工作区修改，均有独立 Release 产物指纹。

| 场景 | 方法与结果 | 证据 |
|---|---|---|
| 大请求批大小 | 单 channel、单 Chunk，1 MiB，1 轮预热、3 轮对照。64 → 256 页/批后，每请求提交 5 → 2 次。Append 为 202.23 → 210.49 MiB/s，Read 为 179.09 → 178.96 MiB/s | [SDK 与 SPDK AIO 分层数据](../../../tests/experiments/results/2026-11-18-single-node-bottlenecks.json) |
| 原生 flush 改造后的常规读写 | 同盘新镜像，4 个 SDK 线程/通道/Chunk，按尺寸做 5 对交错测试。4 KiB 读加长至每轮 16,384 笔再测 7 对，吞吐 27.22 → 26.21 MiB/s，P99 为 1,222 → 1,240 µs | [版本与方法](../../../tests/chaos/results/2026-11-18-native-flush/README.md) · [七对逐轮 CSV](../../../tests/chaos/results/2026-11-18-native-flush/throughput-4k-long.csv) |
| 并发创建薄分配 spdk blob | 64 连接在新 AIO 镜像创建 768 个对象，改造前后各三轮，重启逐 ID 核对。持久化 Create 中位数 495.67 → 492.93 次/秒 | [版本、规模与逐轮结果](../../../tests/chaos/results/2026-11-18-blob-concurrency/summary.json) |

同日还保存了历史覆盖写的物理 I/O 形状，便于还原当时的实验条件。[spdk blob 原位写](../../../tests/experiments/results/2026-11-18-blob-overwrite.json) · [4 KiB 对齐写](../../../tests/experiments/results/2026-11-18-aligned-pwrite.json) · [按字节覆盖写](../../../tests/experiments/results/2026-11-18-byte-pwrite.json)
