# LocalKV 初步并发性能测试

本报告归档于 2026-11-16。各组参测版本、介质和原始数据见[当日性能记录](README.md)。

## 范围与复现

本基准分开回答两个问题：

1. **纯内存索引**：`MemoryLocalKV` 与旧结构等价的 `std::map` 基线相比，固定工作集随机 Get/Put 的开销是多少。
2. **真实 SDK 链路**：多个 Photon SDK 连接经 TCP loopback → Server → ChunkStore → O_DIRECT/native AIO 文件读写，在同一 owner 上有多少 IO 并发能力。

```sh
cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release \
  -DKYTE_ENABLE_PHOTON=ON -DPHOTON_ROOT=/path/to/photon-build \
  -DLIBAIO_LIBRARY=/path/to/libaio.a
cmake --build build-bench --target kyte_localkv_bench kyte_photon_kv_bench -j2
tests/experiments/archive/run-localkv-bench.sh build-bench results
python3 tests/benchmarks/summarize.py results
```

`REPEATS` 默认 3；`OPS_PER_CONNECTION` 默认 1000。每个用例使用独立进程和全新测试目录，脚本只清理自己 mktemp 创建的数据目录。CSV 和环境文件保留。

## 工作负载定义

- 内存测试：100,000 / 1,000,000 条记录；固定随机种子；2,000,000 次迭代，每次 1 Get，偶数迭代再 1 Put。**iterations/s 不是 RPC QPS，也不是单次 Get/s**。填充不计入耗时，checksum 防止优化掉操作并校验基线一致性。std::map 基线保留旧目录结构，但不是整份旧 Server 二进制。
- RPC：1 / 8 / 32 连接，每连接 1000 个请求，4096 B 有效用户数据。多连接各有一个 in-flight；不是单连接 multiplexing。
- `append/read/mixed`：每连接独立 Chunk；mixed 严格交替读写，50:50。预先写入一个已知 4096 B 前缀，读固定前缀并逐字节核验；不是大数据集均匀随机读测试。追加继续增长文件。
- 纯读场景每个 Chunk 初始只有 4096 B，因此第二页仅有 6 B 有效用户数据且 tail LRU 已热；固定前缀读通常为一个磁盘页加缓存尾页。mixed 随追加增长后，同一前缀通常落在两个完整磁盘页中。因此不同 workload 的原始 QPS 不能直接当作相同物理 IO 工作量比较。
- `hot-read/hot-append`：所有连接访问同一 Chunk。hot-append 有意模拟客户端争用相同 expected_offset，不自动重试，冲突计入单独列，**不算成功吞吐**。同 Chunk 目前读写均串行。
- 最终核验 ChunkState.length 与成功追加累积长度一致；抽样 trace 验证 owner TID。
- 成功延迟包含 SDK RPC 和磁盘路径，成功用例的 p50/p99/p999 不包含冲突请求。errors 包含非预期 Result、数据比对和状态核验失败。
- CPU 为进程 user+system time 增量/计时窗口，100% 代表一核；含 SDK、Server、CRC、验证和协程调度，不是纯 KV CPU。
- RSS 为进程生命周期峰值，包含预填充、连接建立、latency 样本和结果整理，不能解释为 KV 独占常驻内存。
- 三次运行取中位数；延迟统计是各次 percentile 的中位数，不是合并直方图。1000 样本的 p999 很不稳定，不用作 SLA 判断。

## 快照干扰测试

8 连接 50:50 混合读写，额外加入 100,000 条 **synthetic 目录记录**（不创建对应 Chunk 文件），比较关闭/开启 checkpoint。每轮 dump 完成后等待 100ms 再开始下一轮；并非每 100ms 就能完成快照。该高频设置是压力测试，不是生产默认建议。CSV 记录已发布 generation，验证确实执行过快照。

快照逐批复制由 owner 执行，后台线程只写不可变数据；统计窗口含其竞争。停止快照和末尾加载校验在计时窗口之后，但 RSS 仍可能包含这些阶段。正常默认较长间隔的影响仍需后续持续测试。

## 环境和局限

2026-11-16 dot 云端 Linux x86_64，CPU 报告 Intel Xeon Platinum 8573C，实际配额/邻居负载未知；工作目录是 overlay filesystem，底层介质未知。GCC/内核/CMake 版本、父提交见 `tests/benchmarks/results/2026-11-16/environment.txt`。Release `-O3 -DNDEBUG`，Photon epoll + Linux native AIO，O_DIRECT；没有使用 SPDK、RDMA、真实远程网络、EC、持久化 ACK 或恢复后的继续写入。

SDK 和 Server 在同进程同 owner 上，以真实 socket 通信。这有利于验证 owner-confinement 和协程交错，但混合了客户端 CPU，不能代表独立客户端服务器部署的上限。O_DIRECT 绕过客户机文件页缓存不代表底层设备/宿主缓存已清空。没有 CPU pinning。当前 CRC32C 是 bitwise 实现；性能结果不能当成硬件 CRC 优化后的极限。

本次基准使用的 4096 B 页装 4090 B 用户数据，4096 B 请求可能涉及多个物理页，写入还可能读取旧尾页。测试只报告有效字节吞吐，没有把它混称为磁盘带宽。

## 结果

最终静默窗口从约 10:27:50 UTC 至 10:29:58 UTC，其他工程线程暂停编译/压测。每组 3 次中位数。63 份原始 CSV 中包含 51 个 RPC 用例，共 **663,000 次尝试、549,000 次成功、114,000 次预期 offset 冲突、0 次非预期错误**。这是初步测量，不是硬件能力承诺。

### 内存索引

| 记录数 | std::map 迭代/s | 新 LocalKV 迭代/s | 加速比 | map / KV 峰值 RSS |
|---|---:|---:|---:|---:|
| 100,000 | 1.79M | 27.59M | 15.4× | 7.63 / 9.21 MiB |
| 1,000,000 | 1.06M | 12.92M | 12.2× | 62.50 / 75.91 MiB |

随机访问下 hash 目录明显减少查询开销，代价是此实现更高的内存使用。此表仅针对已填充的内存目录；不代表端到端提高 12–15 倍，也不包含扩容/建目录时间。

### SDK → TCP → 文件 IO（不同 Chunk）

| 操作 | 连接数 | 成功 ops/s | p50 / p99（µs） | CPU（单核=100%） |
|---|---:|---:|---:|---:|
| 读 | 1 | 5,861 | 148 / 517 | 54.0% |
| 读 | 8 | 12,514 | 557 / 1,483 | 84.2% |
| 读 | 32 | 14,673 | 2,018 / 4,602 | 98.3% |
| 追加 | 1 | 3,171 | 265 / 841 | 48.0% |
| 追加 | 8 | 3,845 | 1,894 / 4,732 | 65.1% |
| 追加 | 32 | 3,987 | 7,627 / 15,516 | 65.7% |
| 读写 50:50 | 1 | 2,934 | 320 / 819 | 41.9% |
| 读写 50:50 | 8 | 4,841 | 1,588 / 4,220 | 72.6% |
| 读写 50:50 | 32 | 4,979 | 6,103 / 12,874 | 75.5% |

多连接能够提供不同 Chunk 的 IO 并发，但 8→32 连接的收益开始饱和，延迟明显上升。读场景进程 CPU 接近一核；追加与混合仍需区分 CPU、物理 IO 放大、调度和磁盘等待。当前结果**不能证明任何一个因素是唯一瓶颈**。

### 同 Chunk 热点

| 操作 | 连接数 | 成功 ops/s | 每轮成功 / 冲突 |
|---|---:|---:|---:|
| 读 | 8 | 5,960 | 8,000 / 0 |
| 读 | 32 | 5,833 | 32,000 / 0 |
| 追加 | 8 | 2,477 | 1,000 / 7,000 |
| 追加 | 32 | 1,300 | 1,000 / 31,000 |

同 Chunk 读受串行化限制，没有随着连接数增加而提高；热点追加的设计语义决定冲突必须返回，更多连接只增加争用。这不是 hash 目录查找失败，也不能把冲突回复算作写吞吐。

### 快照开启/关闭（100k 额外目录记录）

| 配置 | 成功 ops/s | p99（µs） | CPU | 峰值 RSS |
|---|---:|---:|---:|---:|
| 关闭 | 4,727 | 4,694 | 71.0% | 11.42 MiB |
| 高频压力快照 | 4,574 | 5,688 | 104.6% | 17.32 MiB |

本轮中位数吞吐下降约 3.2%，p99 增加约 21.2%，CPU 增加约 33.6 个百分点。CPU 超过 100% 是因为额外快照 OS worker 也计入进程统计。三轮均发布 2 代快照；StopPeriodic 会等待在途 dump 完成，因此该 generation 数包含收尾，不全部代表计时窗口内完成。

这是短时、高频压力结果，不能外推成默认 60 秒周期的固定损耗。快照保存/保留流程还会校验旧快照，存在读 IO，后续需要针对更大目录和持续运行评估。

### 线程计数的解释

CSV 还记录 `getrusage(RUSAGE_SELF)` 的自愿/非自愿 OS context-switch 增量。这不是 Photon fiber 切换次数，也不是请求跨 owner 迁移次数；内核等待、抢占和后台 worker 都可能贡献这些计数。现有有界 trace 中的 OS TID 检查通过，但只能覆盖抽样路径，不证明内核 CQ 收割的每一次都已被追踪。专用 CQ 归属验证应独立于性能测试运行。

下一步重点应是数据路径 profile 和 IO 放大，而不是继续优化已经达到千万级迭代/s 的内存查找。该优先级来自数量级对比，仍需 profile 验证。

### Profiling 可用性探测

当前云环境未安装 `perf`；直接 `perf_event_open` 软件 CPU-clock 事件返回 `errno=13 Permission denied`。`strace -c true` 返回 `PTRACE_TRACEME: Operation not permitted`。因此未取得 perf 火焰图或 syscall trace；没有绕过安全限制。后续使用用户态分段计时/计数和独立 CQ 线程归属测试补足证据。原始探测结果保存在结果目录。

后续已完成控制变量的 CRC 优化对照，见 [CRC 同窗口 A/B](crc-performance.md)。上表保留为优化前阶段记录，不应作为最新性能值。
