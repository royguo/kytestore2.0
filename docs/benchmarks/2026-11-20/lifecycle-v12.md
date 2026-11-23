# V12 生命周期端到端修复性能

2026-11-20T21:49:43.985168+08:00 至 2026-11-20T21:50:48.969360+08:00。分支 `feature/chunk-repair`，实测提交 `f074ffde25bcd2d85da029b1b0ed9e102ae62b68`，两次启动时工作树均干净。使用已编译的 Release ChunkServer、C Library 和内部 Client，经 TCP 回环在两个独立进程之间修复。二者的 spdk blob 都位于 /data00 的 SPDK AIO O_DIRECT 镜像，底层为 ext4 来宾设备 /dev/vdb。源与目标分别绑定 CPU 0、1。

每组运行三轮，每轮复制 128 MiB + 19 B。目标窗口为 1,024 张物理页，完成数据回读、拓扑复核和 journal 发布后才返回。前台对另一个 Chunk 持续执行 4 KiB、QD1 的 Read 或 Append，分别测量独跑和并行修复期间的延迟。表中给出三轮中位数。每轮在 ACK 后和目标强杀重启后都与独立输入逐字节核对，另有 Trim 源缺少权威清单时的失败用例。[已核验的运行方法](../../../tests/benchmarks/replica_repair.py)

| 前台 | 目标修复限额 MiB/s | 先前整块 MiB/s | 本轮整块 MiB/s | 本轮整块秒 | 单页修复 ms | 前台独跑 P99 ms | 修复期间 P99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Read | 不限 | 70.3 | 70.3 | 1.82 | 2.98 | 0.77 | 3.27 |
| Append | 64 | 28.9 | 28.9 | 4.42 | 3.10 | 1.25 | 1.75 |

不限速修复时，同盘其他 Chunk 的读 P99 升至独跑的 4.2 倍。64 MiB/s 预算同时计入目标写入和回读，测得的 28.9 MiB/s 是已验证的用户数据吞吐。两组使用不同的前台操作和限速参数，不能据此把延迟差异单独归因于限速。

基线取相同前台和限速配置的 `76ca08d`，其清理本地 Git 历史后的对应提交为 `6fde5a6`。基线修复期间前台 Read、Append 的 P99 分别为 3.32 和 1.74 ms。本轮三次测量用于检查本机回归。实测时间、各轮样本数、命令、内核与二进制 SHA-256 随原始记录保留。[Read 原始结果](../../../tests/benchmarks/results/2026-11-20-lifecycle/read-0.json) · [Append 原始结果](../../../tests/benchmarks/results/2026-11-20-lifecycle/append-64.json) · [先前结果](replica-repair.md)
