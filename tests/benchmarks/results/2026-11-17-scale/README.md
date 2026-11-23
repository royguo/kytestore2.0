# 2026-11-17 有界 Client / FD / Blob 性能复测

SPDK malloc + TCP loopback，Release，fault injection / coverage 关闭，两端阶段计时均采样 1/64。
32 caller、2 channel、64 KiB 请求、128 次/caller，每个 Append / Read 阶段 256 MiB；逐请求校验数据和 offset。
owner 使用当前 affinity 的首个 CPU，Client 使用余下 CPU。没有与构建或完整 UT 同时运行。
这些是短时内存设备实验，不代表物理 NVMe、真实网络或海量实际 Chunk 的长期性能。

baseline 是上一轮冻结的完整 benchmark 和匹配 Client `.so`，benchmark SHA256
`5edd1c5a1258222c83ce0fb4fba368ae340dd2ca8c220611b21dca4def808566`，
与已提交的 `2026-11-17-client-metrics` provenance 一致；没有混搭不同 C metrics ABI 的产物。
bounded256 / bounded4 使用本次最终 Release，区别仅为 `--max-open-handles 256/4`。
各目录 `provenance.json` 保存完整命令、二进制/库 hash、运行环境与成功状态。
其中 git_head 是本次修改的父提交，工作树明确标为 uncommitted。

总共 32 个串行独立进程，含每组一轮预热；正式样本 50 个 Append / Read。
交错轮换执行顺序，保留全部日志与阶段统计。以下是各组三轮正式结果的中位数：

| 场景 | 版本 | Append MiB/s | Read MiB/s | Append P99 us | Read P99 us |
|---|---|---:|---:|---:|---:|
| 32 Chunk | baseline | 1695.46 | 1918.86 | 1528.06 | 1350.32 |
| 32 Chunk | bounded256 | 1718.91 | 1919.92 | 1465.58 | 1404.76 |
| 32 Chunk | bounded4 | 1610.70 | 1625.58 | 1741.75 | 1773.26 |
| 单 Chunk 自动聚合 | baseline | 1523.39 | 1850.58 | 2202.74 | 1457.25 |
| 单 Chunk 自动聚合 | bounded256 | 1456.79 | 1817.27 | 2478.73 | 1494.30 |

默认缓存跨 Chunk 的吞吐变化为写 +1.4%、读 +0.1%，P99 为 -4.1%、+4.0%。
cache=4 相对同版本 cache=256 的吞吐为写 -6.3%、读 -15.3%；句柄峰值确实维持 4，
例如第 1 轮 Append / Read 分别产生 4090 / 4093 次冷打开与淘汰。该容量明显小于 32 个活动 Chunk，
额外元数据操作的代价可观；不能把句柄上限当作越小越好。

初组单 Chunk 聚合写出现 -4.4% 吞吐、+12.5% P99，因此又补了五轮交错确认（`auto-confirm/`）：

| 操作 | baseline MiB/s | bounded256 MiB/s | 吞吐变化 | P99 变化 |
|---|---:|---:|---:|---:|
| Append | 1469.58 | 1473.51 | +0.3% | +0.2% |
| Read | 1921.62 | 1831.60 | -4.7% | +4.1% |

聚合写的回退幅度没有稳定复现；短跑与线程调度存在波动，不能据此证明没有成本。
单 Chunk 读在两组中观察到 -1.8% / -4.7%，仍需用固定 CPU 拓扑、更多重复与较长持续负载归因；
本轮不把这项结果宣称为性能优化。没有测出可归因的 NVMe 首写屏障延迟。
所有正式样本 Busy 重试为 0；全部 pin 的拒绝与恢复由 UT 独立验证。

复现使用仓库已有统一实验驱动：

```sh
python3 tests/experiments/io_layers_ab.py \
  --variants /tmp/kyte-scale-variants.json \
  --output /tmp/kyte-scale-perf-new-chunks \
  --trials 3 --mode chunks --iterations 128
```

variants 的内容见各 provenance；冻结产物保留在 provenance 记录的 `/tmp` 路径，
源码改变或产物不在时需重新构建/冻结并记录新 hash，不能把已有日志当作新版本成绩。
功能/覆盖率见 [验收记录](../../../ut/results/2026-11-17-scale/README.md)。
