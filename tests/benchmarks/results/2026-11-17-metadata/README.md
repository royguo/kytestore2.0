# 2026-11-17 元数据容量与热路径测量

最终实现：目录方法集中到 `local_kv.cc`，共享 MetadataBudget、Create 预分配、checkpoint 分批恢复。
Release、jemalloc，fault injection / coverage 关闭。未与本任务的构建或 UT 同时运行。
以下为容量/回归观测，不宣称所有读写路径均无性能代价。

## 容量与恢复

`metadata_bench` 的 write / load 分别在独立进程执行；1 轮预热、3 轮正式，表内为中位数。
记录混合 Writable / Sealed / Broken / Deleted，加载后逐条检查长度、状态和 LSN。
测试设置元数据额度 **256 MiB**、总受管预算 512 MiB；未创建物理文件 Chunk 或 SPDK Blob。
load 在 write 后立即执行，没有清空文件页缓存，因此不是冷盘恢复或断电恢复延迟。

| 记录数 | 目录活跃分配 MiB | 加载时元数据峰值 MiB | 加载时受管峰值 MiB | 加载进程 RSS 峰值 MiB | 加载 ms | checkpoint MiB |
|---:|---:|---:|---:|---:|---:|---:|
| 100000 | 10.634 | 11.185 | 11.186 | 17.754 | 14.34 | 5.341 |
| 1000000 | 107.271 | 107.272 | 107.273 | 116.809 | 145.93 | 53.406 |

write 阶段包括构建目录、创建 checkpoint worker、写入/同步和 worker 析构，分别为
36.03 / 327.95 ms，受管峰值 17.635 / 114.273 MiB。它不是纯磁盘写带宽。
10万条时峰值高于最终活跃量，体现 hash 扩容旧新 bucket 共存；不能只用平均 bytes/record 配置硬限额。
默认 64 MiB **不能容纳百万条目录记录**，SPDK 还需额外 locator 额度。

容量数据在 `capacity-final/`；`capacity/` 是拆分实现文件之前的观测，不能混作最终产物。
`measure-final.py` 保存当时的驱动与参数；重跑需使用新的临时 output 目录和对应构建路径。
本实验没有测量旧版 checkpoint loader 的同条件 RSS/时间；减少全量解码副本是实现事实，
不是声称通过此次实验测出了某个 before/after 百分比。

## 目录 Get / Put

固定随机序列，500万次 Get、其中一半紧接 Put；同一数据集按版本交错执行，1 轮预热、3 轮正式。
两个版本的 checksum 相同。以下是 ns/iteration 中位数；迭代包括随机选 ID、Get 和可选 Put。

| 记录数 | baseline | 最终实现 | 变化 |
|---:|---:|---:|---:|
| 100000 | 44.996 | 45.096 | +0.22%（+0.10 ns） |
| 1000000 | 67.655 | 69.570 | +2.83%（+1.91 ns） |

已有记录的更新不扩容、不申请元数据额度，但新增未发布状态检查和状态计数判断不是零成本。
这些数值不能直接解释全链路吞吐变化；没有把目录 microbenchmark 当作设备或 RPC 性能。

## SDK → Client → RPC → ChunkFS → SPDK malloc

使用冻结父提交产物与最终完整 benchmark、各自匹配的 Client library。
32 caller、2 channel、64 KiB 请求、128 次/caller；每个 Append / Read 阶段 256 MiB。
逐请求验证 payload、offset，全部正式样本 Busy 重试为 0。服务端/客户端计时默认采样 1/64，
此短跑关闭周期 metrics reporter。没有物理 NVMe 或真实跨机网络。

最终使用 CPU 0、2、4、6、8、10、12、14：owner 在 0，Client 使用其余核，避免 SMT sibling 共核。
这是 affinity 约束，不是宿主独占隔离。每组 1 轮预热 + 5 轮交错正式测试，表内为中位数：

| 场景 | 操作 | baseline MiB/s | 最终 MiB/s | 吞吐变化 | baseline P99 us | 最终 P99 us |
|---|---|---:|---:|---:|---:|---:|
| 32 Chunk | Append | 1838.95 | 1754.89 | **-4.57%** | 1391.99 | 1442.80 |
| 32 Chunk | Read | 1987.42 | 2008.34 | +1.05% | 1282.56 | 1292.98 |
| 单 Chunk 自动聚合 | Append | 1379.21 | 1443.10 | +4.63% | 2399.56 | 2323.03 |
| 单 Chunk 自动聚合 | Read | 1953.13 | 1984.02 | +1.58% | 1365.47 | 1307.56 |

跨 Chunk 写 CPU 时间由 0.314967 s 增至 0.323009 s（+2.55%）。**不能据本轮宣称写入无退化。**
最终采样中，Client queue wait 均值 946.99 → 975.57 us，总耗时 1054.04 → 1095.01 us；
服务端 Chunk 15.49 → 15.46 us，page work 5.54 → 5.47 us，backend IO 6.22 → 6.35 us。
没有新增热路径元数据分配，采样也未显示 Chunk / IO 段明显变慢；但这些现象不足以证明
调度、代码布局或 Client CRC 中的某一个就是根因。聚合组大小和抽样量不同，不能把组内阶段均值直接比较为单请求成本。

## 对照与测量边界

全部结果保留，避免只挑选有利轮次：

| 目录 | 内容 / 用途 |
|---|---|
| `chunks-initial/`、`auto-initial/` | 拆分前、CPU 24–31、各3轮；跨 Chunk 写 -8.79%，聚合写 -1.97% |
| `chunks-contended/`、`auto-contended/` | 补测期间发现另一项 clang/ld 编译占用相同 CPU；两个版本均显著变慢，**不用于归因或验收结论** |
| `environment/` | 当时的进程 CPU 观测和物理核映射，没有干预其他任务 |
| `chunks-separate-cores/`、`auto-separate-cores/` | 拆分前，切换到 CPU 0、2…14，各5轮；跨 Chunk 写 -6.63%，聚合写 -1.77% |
| `chunks-no-timing/` | 同 CPU、两端关闭分层计时，各5轮；跨 Chunk 写 -4.68%，计时不是唯一解释 |
| `chunks-split-control/` | 旧版本、拆分前、拆分后同组交错5轮：写 1750.76 / 1737.77 / 1766.94 MiB/s；此前回退幅度未稳定复现，不能把差异全部归因于文件拆分 |
| `chunks-final/`、`auto-final/` | 最终代码完整回归之后的5轮结果，主表引用此组 |
| `profile/` | 软件 cpu-clock 用户态采样，含启动、读写、校验及退出；主要采样落在 CRC、memcpy/memset，样本量不足以给小差异确定归因；cycles/instructions 不受环境支持 |
| `capacity-failed-chunks-*/` | 尝试增大每线程次数到512/192时，冻结基线的固定512 MiB EAL内存不足，**IO 开始前失败，不计入性能样本** |

后续先对跨 Chunk 写做更长稳态、控制 CPU 频率/调度与 Client/Server 因素的归因。
现有冻结工具受固定 EAL 容量约束，不能用失败的大工作集尝试冒充较长负载。
此次容量拒绝与恢复安全验收通过，性能回退仍是公开的后续项。

## 产物与复现

父提交 `012a24500e4ffd8ac39e00c457ff2e21dd820890`。最终 `source-files.sha256` 与 UT 验收一致；
各 provenance 的 HEAD 是该父提交，working tree 明确为 uncommitted，hash 区分实际测试产物。
baseline benchmark SHA256：`d28d823a878e3e9462b4272f8fbf43df48b6971bb4d2c6713d7df93d3f0d0ce6`；
最终 benchmark SHA256：`0980135c5ebffa82ae106ff6630e3bf9de36452dc7bed35a5e1e2498d0b2dc68`。
其余二进制/Client hash、完整命令与状态在每组 `provenance.json`。归档文本只统一 LF 并清理行末空白，数值不变。

```sh
taskset -c 0,2,4,6,8,10,12,14 python3 tests/experiments/io_layers_ab.py \
  --variants /tmp/kyte-metadata-final-variants.json \
  --output /tmp/kyte-metadata-new-run --trials 5 --mode chunks --iterations 128
metadata_bench write /tmp/metadata-new-checkpoint 1000000
metadata_bench load /tmp/metadata-new-checkpoint 1000000
```

variants 内容见最终 provenance；冻结产物丢失或源码变化时必须重新构建、冻结并记录新 hash。
[功能验收](../../../ut/results/2026-11-17-metadata/README.md)、[设计与后续](../../../../docs/discussion/metadata-capacity.md)。
