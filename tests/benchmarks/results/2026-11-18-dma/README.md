# RPC 读写共用 DMA 页：对照实验（2026-11-18）

基线：`main` 的 `96dd806528ced36626627042e2caf1ccb7f7a4be`。
新版本为该提交加本轮修改；编译源码和最终二进制哈希见 [回归证据](../../../ut/results/2026-11-18-dma/README.md)。
`baseline.json` 保存修改前冻结的二进制校验和，驱动同时核对各版本实际加载的 Client 共享库路径。

## 方法与范围

- Release，关闭覆盖率和故障注入；同一机器，SPDK malloc + TCP loopback，经正式 C++ SDK/C ABI/ClientCore。
- 每组一轮预热 + 五轮正式运行，baseline/DMA 交替先后；两版串行执行，不与本轮编译/UT 混跑。
- 每个读/写阶段 256 MiB，验证内容及 offset；下面为五轮中位数，包含 SDK、CRC、调度和模拟设备成本。
- 绑核 `14,16,18,20,24,26,28,30`，owner 使用第一个 CPU；相同 NUMA 节点、不同物理核心。
  绑核不是独占隔离，其他进程、调频、网络调度仍可造成波动。
- 未测物理 NVMe、跨机网卡、生产持续负载。RSS 是包含 Client、malloc bdev 的基准进程峰值，不是独立 Server 的稳态 RSS。
- 64/16 MiB 每轮仅 4/16 次操作，其 P99 实际接近样本最大值，不能外推生产尾延迟。

## 最新完整对照

吞吐单位 MiB/s，箭头为 baseline → DMA。

| 负载 | Append | Read | 峰值 RSS MiB |
|---|---:|---:|---:|
| 64 KiB / 32 Chunks / 2 channels | 1856.0 → 1805.5 (-2.7%) | 2035.6 → 2125.3 (+4.4%) | 391.4 → 407.8 |
| 64 KiB / 同 Chunk 自动聚合 / 2 channels | 1407.0 → 1492.6 (+6.1%) | 1942.1 → 2115.3 (+8.9%) | 364.1 → 433.4 |
| 64 KiB / 32 Chunks / 32 channels | 1699.9 → 1772.3 (+4.3%) | 1954.1 → 2189.3 (+12.0%) | 395.5 → 409.3 |
| 1 MiB / 8 Chunks / 2 channels | 2768.2 → 2892.1 (+4.5%) | 2747.7 → 2818.4 (+2.6%) | 381.9 → 418.9 |
| 16 MiB / 2 Chunks / 2 channels | 1101.3 → 1889.2 (+71.5%) | 1052.7 → 1256.7 (+19.4%) | 452.8 → 493.5 |
| 64 MiB / 1 Chunk / 2 channels | 805.4 → 1101.9 (+36.8%) | 613.9 → 732.8 (+19.4%) | 547.7 → 556.4 |

所有正式运行的 Busy 重试为 0。64 KiB 两 channel 写入本组下降约 2.7%；此前七轮复测持平，
因此不认定小 IO 写入有稳定收益，也不以波动为由隐藏下降。当前优势集中在大 IO 和并行读取。

| 大 IO 写入 | 样本 P99/最大延迟 ms | 进程 CPU 秒 / 256 MiB |
|---|---:|---:|
| chunks16m | 28.58 → 17.43 | 0.332 → 0.245 |
| chunks64m | 56.42 → 37.21 | 0.359 → 0.264 |

## 复制与内存证据

`final/*/*-stages.csv` 记录各次埋点。每阶段 256 MiB，以下为 64 KiB 跨 Chunk 的五轮中位数：

| 计数 | 原版本 | DMA 版本 |
|---|---:|---:|
| append page_copy_bytes | 319.625 MiB | 39.711 MiB |
| append staging_copy_bytes | 0.000 MiB | 0.000 MiB |
| read page_copy_bytes | 256.250 MiB | 0.250 MiB |
| read staging_copy_bytes | 0.000 MiB | 0.000 MiB |

剩余 page copy 来自非整页追加的旧尾页快照/前缀和读取尾页快照；完整页请求的专项 UT 验证
page/staging 两项均为 0。这些计数只覆盖指定应用复制点，不能证明 TCP 内核或 malloc bdev 内部没有复制。
`dma_peak` 旧列仅统计短期 IO 池，新请求池由 `request_dma_*` 指标单独记录。

请求 DMA 容量默认 128 MiB，启动预热并触碰一笔当前 Chunk 容量允许的最大 IO 所需页面；
因此最低驻留内存上升，尤其小 IO 访问大容量 Chunk 时也会预热最大 IO。
这笔缓存按 owner 有界，不随 Chunk 数增长。达到请求池上限时明确返回 Busy，容量拒绝与 IO 排队分别监控。

## 调优过程与保留证据

1. `initial/`：去掉 payload 搬运后、尚未扩大启动预热的五轮结果。
2. `prewarm-control/`：同一 DMA 实现中增加启动预热的三轮控制实验。
   64 MiB 写样本最大延迟 58.45 → 37.03 ms；16 MiB 为 29.71 → 18.08 ms。
   预热降低冷请求延迟的观测成立，但未采集缺页硬件计数，不能把全部变化确定归因于缺页。
   对照中的读吞吐分别 -1.4% / -3.9%，没有宣称所有指标同时改善。
3. `before-vector/`：预热后、Photon readv/writev 包装层仍会克隆 iovec 的完整五轮数据。
   `before-vector-small-confirm/` 是针对 64 KiB 写入下降的七轮复测，写吞吐持平、读 +3.7%。
4. `vector-control/`：改用借用栈描述符的向量 recv/send，三轮结果；16 MiB 曾出现写 -8.1%、读 -10.3%。
   `vector-confirm/` 对该项七轮复测为写 -0.4%、读 +5.1%，因此不将额外吞吐变化归为稳定的包装层收益。
   保留此改动的依据是减少确定存在的描述符分配/复制，并继续由统一循环处理短读短写与 deadline。
5. `final/`：最新代码相对原始冻结基线的五轮完整对照，本文主表唯一来源。

每个目录的 manifest 保存二进制哈希、实际库解析结果、命令和核绑定；初始/控制组保存结果 CSV、manifest 与驱动日志，
完整逐次日志和阶段 CSV 保留在 `final/`、`before-vector/` 及七轮小 IO 复测目录。
初始/控制组完整临时产物路径记录于 manifest，不能假定这些临时目录长期存在。

## 复现

基线必须包含同版本的 `chunkserver_bench`、`libkytestore_client.so.1` 和 CMakeCache.txt。
驱动拒绝覆盖已有输出目录，并校验关闭 coverage/fault injection 及库路径。

```sh
python3 tests/benchmarks/results/2026-11-18-dma/compare.py \
  --baseline /tmp/kyte-dma-baseline-96dd806 \
  --build /tmp/kytestore-scale-hardening-release \
  --output /tmp/kyte-dma-repeat --trials 5
```
