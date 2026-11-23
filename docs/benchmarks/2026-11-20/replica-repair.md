# 两个 ChunkServer 的页修复和整块替换

2026-11-20 18:52:30–18:56:17（北京时间）。分支 `feature/chunk-repair`，提交 `b8e7c9cae617796c2a28e593eeac62fb3ca070bd`，六组性能运行开始时工作树均干净。Release 启用 Photon、SPDK 和 jemalloc，关闭故障注入和覆盖率。每组 JSON 记录了运行命令、两端使用的正式服务程序、发起修复 RPC 的原生 Client 程序和前台 C Library 的 SHA-256。

## 环境与方法

- Linux 5.15.120.bsk.3-amd64，KVM，Intel Xeon Platinum 8582C。源、目标进程分别绑定 CPU 0、1，通过 TCP 回环通信。两个独立的 SPDK AIO O_DIRECT 镜像位于同一 `/data00` 挂载点，客机设备为 ext4 上的 `/dev/vdb`。本组数据测到同盘竞争和本地网络开销。跨机和直通 NVMe 需独立测量。
- 普通副本每轮新建一个薄分配的目标和源，各写入不同的伪随机数据，共 128 MiB + 19 B。首先原位修复一张中间数据页，核对修复页及左右相邻页，再执行整块替换；发布前做全量回读，返回后和强杀重启后，驱动分别逐字节与独立原始输入对照。
- 性能计时期间禁用定时 chunk_meta_checkpoint，独立恢复用例另测快照路径。目标每次处理 1,024 张数据页，单窗口 4,179,968 B 用户负载。每个配置独立跑三轮，另有一轮 128 MiB EC。RPC 计时由原生 Client 在连接建立后开始，涵盖源定位、网络读取、写入、同步、本地回读和发布。目标页修复计时也包含建立源视图和校验。驱动启动和结果二次核对在计时外。
- 前台负载为同一目标盘上的另一个 Chunk、一个 SDK/C Client 连接、QD1、每笔 4 KiB。Read 每次校验数据；Append 使用建议 offset，随后逐笔核对序号和全部数据。先测约 350 ms 无修复的基线，再持续到修复 RPC 返回。P99 为各轮 P99 的中位数；每轮样本数和最大值保存在 JSON。页修复时段单独计时。

## 普通副本

| 前台 | 目标盘修复限额 MiB/s | 一张页 ms | 整块 MiB/s | 整块秒 | 前台独跑 P99 ms | 同时修复 P99 ms |
|---|---:|---:|---:|---:|---:|---:|
| Read | 不限 | 2.91 | 70.3 | 1.82 | 1.01 | 3.31 |
| Read | 64 | 3.09 | 28.9 | 4.43 | 0.98 | 1.51 |
| Read | 32 | 3.36 | 15.4 | 8.31 | 1.03 | 1.39 |
| Append | 不限 | 3.20 | 69.3 | 1.85 | 1.22 | 3.31 |
| Append | 64 | 3.49 | 29.2 | 4.39 | 1.20 | 1.65 |

限额按目标数据页的写入和校验回读合并计费。一份用户数据至少触发等量的目标写入和回读，因此 64 MiB/s 的物理预算对应约 32 MiB/s 的逻辑上界。源盘读取、目标元数据、TCP 和前台 I/O 另计。同盘修复仍会抬高前台尾延迟。部署时可以按本盘的前台 P99 预算设定上限。[普通副本 Read 逐轮数据](../../../tests/benchmarks/results/2026-11-20-replica-repair/read-0.json) · [64 MiB/s](../../../tests/benchmarks/results/2026-11-20-replica-repair/read-64.json) · [32 MiB/s](../../../tests/benchmarks/results/2026-11-20-replica-repair/read-32.json) · [前台 Append，不限速](../../../tests/benchmarks/results/2026-11-20-replica-repair/append-0.json) · [前台 Append，64 MiB/s](../../../tests/benchmarks/results/2026-11-20-replica-repair/append-64.json)

## EC(6,3)

源进程提供 0、1、3、5、7、8 号六个真实 Sealed 分片，目标在 CPU 1 本地重建缺失的 2 号数据分片。数据由独立的多项式实现生成，对页范围及整片都逐字节核对，每组末轮强杀并验证封存状态、footer 和数据。表中速率为恢复出的单分片用户字节除以 RPC 耗时；源端需要读取约六倍的用户字节。EC 计时期间没有叠加前台 QD1 负载。

| 目标分片用户字节 | 轮数 | 目标限额 MiB/s | 一张页 ms | 整片秒 | 重建 MiB/s |
|---:|---:|---:|---:|---:|---:|
| 8,388,627 | 3 | 不限 | 6.03 | 0.248 | 32.3 |
| 8,388,627 | 3 | 64 | 5.56 | 0.449 | 17.8 |
| 8,388,627 | 3 | 32 | 4.23 | 0.696 | 11.5 |
| 134,217,747 | 1 | 不限 | 5.66 | 5.413 | 23.6 |

源和目标都在单机，六个源分片共用一个源进程。真实跨机拓扑下的带宽和延迟需要另测。[128 MiB EC 原始记录](../../../tests/benchmarks/results/2026-11-20-replica-repair/ec-full.json)

## 最终代码复测

提交 `76ca08d390202bf336574f95bd98c9c0e851f805` 加入同一 Chunk 残留修复对象的重试保护。上一个临时对象或旧读仍占用物理实例时，再次整块修复返回 `Busy`，待 maintainer 回收后可重试。2026-11-20 19:00:02–19:01:13（北京时间） 在相同环境再次运行两组基准，每组三轮。完整 UT 使用同一构建产物。

| 最终版本场景 | 128 MiB 整块 MiB/s | 前台独跑 P99 ms | 同时修复 P99 ms |
|---|---:|---:|---:|
| 前台 Read，不限速 | 70.3 | 1.14 | 3.32 |
| 前台 Append，限 64 MiB/s | 28.9 | 1.24 | 1.74 |

每轮同时复核原始副本字节、重启读回和封存 EC 副本。[最终版本不限速](../../../tests/benchmarks/results/2026-11-20-replica-repair/final-read-0.json) · [最终版本限速](../../../tests/benchmarks/results/2026-11-20-replica-repair/final-append-64.json)

## 复现

先准备普通 Release 构建目录及 `/data00` 上的临时目录。每次运行选择一个全新的输出目录。只会格式化测试创建的私有镜像。

```bash
python3 tests/benchmarks/run.py chunkserver --mode repair --backend spdk-aio \
  --build-dir build-release --data-dir /data00/bench --output /tmp/repair-read64 \
  --trials 3 --repair-mib 128 --ec-shard-mib 8 --repair-window-pages 1024 \
  --repair-foreground read --repair-io-mib-per-second 64
```

前台写对照使用 `--repair-foreground append --ec-shard-mib 0`；满尺寸 EC 使用 `--trials 1 --ec-shard-mib 128`。[实现与调用契约](../../discussion/chunk-repair.md) · [进程故障测试回执](../../../tests/chaos/results/2026-11-20-replica-repair/repair-crash.json)
