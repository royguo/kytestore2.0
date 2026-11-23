# ChunkServer 单机混沌循环与修复性能

2026-11-20，北京时间。实测版本为 `feature/chunk-repair@e03671ae2b44ff8ddb8cfebedf6159f448ebec35`。使用 /data00 上的私有 SPDK AIO 镜像，每次启动都检查写 FD 的 O_DIRECT 标志。底层为 ext4 客机设备 /dev/vdb，源、目标是经 TCP 回环通信的独立 ChunkServer 进程，副本拓扑来自 mock MetaServer。基础、Photon/SPDK Release、故障注入构建分别通过 12、48、51 项 UT。新增三个注入点只编入故障构建。[构建指纹和测试回执](../../../tests/chaos/results/2026-11-20-replica-soak/acceptance.json)

## 单机结果

| 运行 | 种子 | 墙钟时长 | 观测结果 |
|---|---|---:|---|
| 完整混沌矩阵，连续三轮 | 42610–42612 | 10.3 分钟 | 324 项通过。每轮核对两种 journal 失败的 Delete 行为、正常读写及重启，另覆盖设备空间不足、内存预算、CPU 竞争、网络 CRC、等待队列及 IO Hang。 |
| 修复专项，连续三轮 | 42330–42332 | 2.7 分钟 | 84 项通过。每轮必测 13 个边界组合，另选 12 次 10%、35% 或 80% 的注入，记录实际命中序号。 |
| 单目标进程长跑 | 42777 | 23.8 秒 | 同一进程发布 256 个不同的物理实例，收到 376 次修复调用，同盘其他 Chunk 完成 1,856 对带实际 offset 的 Append 和逐字节 Read。强杀重启后重新核对最后的修复数据及全部前台 ACK。 |

前两组实际触发 110/132 个单点修复试验，RPC 返回码、发布标志、UID、EOF、读边界及成功读取的字节均按独立输入核验。连续隔离和替换用例还核对了 54 次发布的 metrics 与回执。两条循环有部分并行，时长分别统计。[完整轮次](../../../tests/chaos/results/2026-11-20-replica-soak/full-manifest.json) · [修复轮次](../../../tests/chaos/results/2026-11-20-replica-soak/replica-manifest.json)

完整矩阵中有 1,536 对无注入并发写读和 36 次随机停机切点，这些切点记录的已 ACK 字节损失为 0。Read 和 Append 的 IO 永久不返回时，另一个 Chunk 仍成功读写。主动停机后，客户端在 19–26 ms 断连，停机工具在 2,056–2,063 ms 强制终止挂住的进程，原盘重启后成功追加。该项覆盖进程退出和恢复。内存测试触发预算拒绝与分配错误，真实 cgroup OOM-kill 和 SSD 整机掉电仍需对应环境验收。[逐项回执](../../../tests/chaos/results/2026-11-20-replica-soak/full-42610.json)

长跑期间出现的 Busy、注入的资源和 I/O 错误均计入重试，失败不能发布新 UID。停注入后修复成功数及 verified_bytes 与所有成功回执相符，chunk_meta_checkpoint 追平最新 chunk_journal_sn，目录仅余两个活跃物理定位记录，准备中记录为零。长跑对同一目标 PID 每 750 ms 采样一次。从第 2 秒开始到该 PID 退出，观测到的 RSS 范围为 103.6–104.2 MiB，打开的 FD 为 36–41 个。[长跑回执与采样](../../../tests/chaos/results/2026-11-20-replica-soak/resident-42777.json)

## 实际失败和处理

| 场景 | 观测到的结果 | 当前处理 |
|---|---|---|
| 旧 spdk blob 删除成功，随后设备 flush 单次失败 | 后台将已经删除的物理 ID 判为归属不明，12 秒后两个活跃对象仍占三个定位记录，影响同 ID 复用。 | 已修复。保留实例校验，重试未完成的 flush 后释放定位记录。测试要求原进程重新 Create 同 ID，强杀重启后读取新数据。 |
| 刚删除的 ID 重新 Create，Create 的 journal 已写入但同步报错，此时再次 Delete | 原实现返回成功并删除新对象，重启重放后新目录项指向缺失的 spdk blob，状态变成 BrokenNotAvailable。 | 已修复。盘级隔离期间 Delete 返回 JournalUnavailable。等待旧读者结束的 Delete 同样会复查。恢复后由 journal 选择保留哪个实例。 |
| 中间版本 4fc81ad，种子 42220，源端准备数据时 Seal 超过 500 ms | 在与其他构建/测试同盘并跑时，服务日志记录 531,090 µs 在途请求，客户端读到 EOF，测试退出 1。未启用该源的注入计划。 | 记录为该轮失败。复制原盘镜像重启，状态为 Sealed，66,280 字节逐字节一致。重试和再次强杀后仍然一致。同一旧二进制和 500 ms 截止时间另跑三次相同源端建盘及 Seal，三次均成功，均在重启后核对了全部数据。调用方遇到断连要先查询状态。 |
| EC(6,3) 的六个健康源中混入另一个条带版本的一页 | Release 无注入。源数据长度、封存时间、页内 CRC 均有效。Install 返回成功，报告校验 24,511 B，独立基准却发现 4,064 B 不同，重启仍能读出这些错字节。同代六源对照全量一致。 | **分布式自动修复发布门禁未通过。** 建议封存时由上层登记不可变条带版本及各目标分片的权威内容摘要，Install/Replace 在已有回读过程校验，匹配后再写发布 journal。 |

两个本地缺陷都用修改前的程序复现，并保留实际错误回执。EC 反例由正常 Append/Seal 写出不同内容，不依赖破坏本地介质。目标目前把源端重建得到的字节作为回读对照，同一错误源同时影响两者。七个同代源中单片读超时的正向用例则要求本次安装保持不可见，重试用剩余六片重建，安装后和重启后分别通过独立的逐字节校验。[修复前后证据](../../../tests/chaos/results/2026-11-20-replica-soak/acceptance.json) · [EC 反例原始回执](../../../tests/chaos/results/2026-11-20-replica-soak/ec-authority.json)

## Release 性能

混沌循环结束后，单独运行无注入的生产服务。每组 3 轮，每轮修复 128 MiB + 19 B，源/目标 owner 分别在 CPU 0、1，前台对另一个 Chunk 做 4 KiB QD1 操作。整块吞吐按通过回读并已发布的逻辑字节计算。表中为三轮中位数，箭头从同机同配置的 f074ffd 指向本次结果。目标 64 MiB/s 限额同时计算落盘和回读。[历史基准](lifecycle-v12.md)

| 前台及目标修复限额 | 整块修复 MiB/s | 本次单页修复 ms | 本次前台独跑 P99 ms | 修复期间前台 P99 ms |
|---|---:|---:|---:|---:|
| Read，不限速 | 70.3 → 70.3 | 2.82 | 0.98 | 3.27 → 3.30 |
| Append，64 MiB/s | 28.9 → 28.9 | 2.64 | 1.20 | 1.75 → 1.77 |

另有一组同盘并跑观察，在完整混沌仍占用同一 /dev/vdb 时运行相同的 Release 基准。Read 组为 58.5 MiB/s、前台 P99 4.49 ms，Append 组为 26.5 MiB/s、前台 P99 1.84 ms。该组的后台负载随测试阶段变化，仅用于展示争用时的实测范围。[并跑 Read](../../../tests/benchmarks/results/2026-11-20-replica-soak/contended-read-0.json) · [并跑 Append](../../../tests/benchmarks/results/2026-11-20-replica-soak/contended-append-64.json)

性能数据始末时间、每轮样本数、进程二进制指纹和完整命令都在原始记录中。此处测量短时单机负载，尾延迟随盘队列和宿主调度有波动。[前台 Read](../../../tests/benchmarks/results/2026-11-20-replica-soak/read-0.json) · [前台 Append](../../../tests/benchmarks/results/2026-11-20-replica-soak/append-64.json)

## 复测

```sh
python3 tests/chaos/run.py chunkserver --build-dir build-chaos --backend spdk-aio \
  --data-dir /data00/scratch --output /data00/scratch/chaos-full --seed 42610 --trials 6 --rounds 3
python3 tests/chaos/run.py chunkserver --build-dir build-chaos --backend spdk-aio \
  --data-dir /data00/scratch --output /data00/scratch/chaos-replica --seed 42330 --trials 12 --rounds 3 --replica-faults-only
python3 tests/experiments/ec_repair_authority.py --build-dir build-release \
  --data-dir /data00/scratch --output /data00/scratch/ec-authority.json
```

混沌测试要求输出目录路径尚未创建，scratch 目录已存在。EC 实验发现错误发布时会返回退出码 1 并保留镜像，以便修正发布契约后复测。[测试入口与构建说明](../../../tests/README.md)
