# 2026-11-16 · LocalKV 与文件 I/O

早期版本运行在共享云主机上，使用 Xeon Platinum 8573C、GCC 14.2 Release、Photon 和 Linux native AIO。RPC 走 TCP loopback，数据文件使用 overlayfs 和 O_DIRECT。三组隔离测试原始日志为 UTC，下表已换算成北京时间。LocalKV 记录的原仓库基线为 `20d248adc42847d7b300b9a0b32cefae2d840f69`，环境文件另存实际参测源码的 SHA-256。[环境与源码](../../../tests/benchmarks/results/2026-11-16/environment.txt)

| 北京时间 | 场景与参测版本 | 代表结果 | 报告与证据 |
|---|---|---|---|
| 18:27:57–18:30:53 | hash LocalKV 与 std::map，10 万/100 万条。另测 SDK 文件读写，1/8/32 个连接，三轮 | 100 万条时内存索引 1.06M → 12.92M ops/s。文件链路 8 连接读 12,514 ops/s | [报告](localkv-benchmark.md) · [原始汇总](../../../tests/benchmarks/results/2026-11-16/summary.txt) |
| 18:37:21 启动 | 同机 CRC A/B，4 KiB 输入，RPC 基准二进制 SHA-256 前缀 `b27eebbcf726` → `07bc05a9e2d6` | SSE4.2 单次 0.470 µs，8,303.5 MiB/s。三种实现的累计校验和一致 | [报告](crc-performance.md) · [版本与时间](../../../tests/benchmarks/results/2026-11-16-crc-ab/environment.txt) |
| 18:51:46 启动 | 同 Chunk 历史页、尾页、一写多读。串行读写锁与读快照对照，RPC 二进制 `0895e3c52908` → `c943c4a1a9b2` | 8 个 reader 固定读历史页，3,084 → 17,915 ops/s，读 P99 从 7.261 降至 1.255 ms | [报告](concurrent-read-performance.md) · [版本与时间](../../../tests/benchmarks/results/2026-11-16-read-ab/environment.txt) |
| 当日，原始日志只记日期 | native AIO 4 KiB、QD1，每种模式每轮 4,096 笔，三轮轮换。独立探针的提交 SHA 和二进制指纹未留存 | 扩文件时 `io_submit` 的 P50 为 74.8–104.3 µs，覆盖已初始化 extent 为 13.3–13.4 µs | [报告](aio-submit-investigation.md) · [采样 CSV](../../../tests/benchmarks/results/aio-submit-20261116.csv) · [调度计数](../../../tests/benchmarks/results/aio-submit-rusage-20261116.log) |

对应的 Photon 线程归属检查跟踪了 378 次提交与完成，可用于解释 RTC 调度行为。[线程归属验收](photon-owner-audit.md)
