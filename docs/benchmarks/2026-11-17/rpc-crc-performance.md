# RPC CRC32C 与大 IO 验证

本报告归档于 2026-11-17。各组参测版本、介质和原始数据见[当日性能记录](README.md)。

2026-11-17，同一主机三轮串行对照；自有代码为未提交工作区。原始日志、CSV 和二进制
SHA256 位于 [结果目录](../../../tests/benchmarks/results/2026-11-17-rpc-crc/provenance.json)。
旧版本使用保存的完整 executable + Client `.so`，新版本只支持 wire v3；没有为性能测试
在新 Server 中保留旧协议。原始 CRC 源码也保存在临时基线目录。

## CRC 单项

固定第一个允许 CPU，4 KiB / 1 MiB / 16 MiB / 64 MiB，每轮每用例累计扫描 512 MiB。
交替 before/after 顺序，每次改变输入一个字节并累计 checksum，所有相同输入 checksum 一致。
对照旧单累积器 SSE4.2 与新三累积器 + GF(2) 合并实现，没有改变多项式或磁盘格式。

| 数据长度 | 旧 MiB/s 中位数 | 新 MiB/s 中位数 | 倍率 |
|---|---:|---:|---:|
| 4 KiB | 6037.8 | 20394.2 | 3.38× |
| 1 MiB | 5651.1 | 20813.4 | 3.68× |
| 16 MiB | 5606.1 | 15860.0 | 2.83× |
| 64 MiB | 5572.2 | 15451.7 | 2.77× |

64 MiB 一次 CRC 约 4.14 ms；这是微基准，不能替代网络或磁盘吞吐。
portable / 硬件派发使用独立参考向量、随机种子、错位地址、768/3072 字节并行边界、
增量拼接、64 MiB 数据做差分测试。未为整个进程启用 `-march=native`。

## 完整链路

真实 SPDK malloc Blobstore，server 固定一个 CPU，Client/调用线程用其余 CPU。
每条读回内容和自动 offset 均验证；三轮 27 个独立进程、54 行 RPC 结果。
这是整次修改的 A/B，包含新增帧 CRC、磁盘 CRC 加速、SDK 分配复用和收发协作变化，
不能把所有变化都归因于 CRC 算法。单位 MiB/s，取三轮中位数：

| 场景 | 旧 | 新 | 变化 |
|---|---:|---:|---:|
| 32 Chunk / 64 KiB append | 1347.5 | 1564.7 | +16.1% |
| 32 Chunk / 64 KiB read | 1602.1 | 1911.4 | +19.3% |
| 32 Chunk / 1 MiB append | 1711.0 | 1950.9 | +14.0% |
| 32 Chunk / 1 MiB read | 1712.3 | 2123.5 | +24.0% |
| 单 Chunk / 64 KiB 自动聚合 append | 1549.0 | 1298.2 | **-16.2%** |
| 单 Chunk / 64 KiB read | 1586.7 | 1730.7 | +9.1% |

单 Chunk 聚合写的回退必须保留：新增整帧处理和调度会付出代价，本次没有隔离其各自贡献。
不能据多 Chunk 的提高声称所有工作负载都提高。

新增大请求只测新版本：4 MiB（8 调用线程）append/read 1202.0/1870.6 MiB/s，
16 MiB（2 线程）957.4/850.0，64 MiB（1 线程）778.1/610.7。
这些大请求样本较少，且调用线程数不同，用于确认链路，不据此推导最佳 IO 尺寸或 P99 SLA。

混合负载另做三轮：同一 SDK 两个 channel，同时 16 次 64 MiB Read 与持续 4 KiB Read。
每轮在大请求期间完成 1641/1853/1961 次小请求；小请求 P99 为 2.570/2.538/2.613 ms。
大请求中位延迟约 42 ms。三轮最终记录 Busy 重试均为 0；一次初始试跑遇到合法 Busy，
失败日志保留为 `mixed-before-busy-backoff.log`，harness 此后仅重试 Busy，并将次数和
等待时间计入最终结果，不重试 CRC、Unknown 或 IO 错误。固定延迟的准入反馈仍可能
在大 IO 下触发 Busy，不能把软阈值放行理解为不受资源与准入约束。

## 拷贝和资源边界

- CRC 按 iovec / 接收片段增量计算，不拼接 payload；单 owner 内每约 1 MiB 协作让出 CPU。
- SDK Read 在预留后直接使用最终字符串，同尺寸重复读取复用空间，避免二次接收缓冲和清零。
- Server Append 接收缓冲不清零；网络 CRC 完成前不执行存储。
- Client/Server 在途预算默认各 256 MiB，计费 `2*length+8192`；永久超预算与暂时 Busy 分开。
- TCP 内核复制、页格式封装/解包、要求失败保持原 buffer 的 C Read 仍有复制。
- malloc 结果不是物理 NVMe 性能；文件与 SPDK AIO 另有 16/64 MiB 实际读写测试。

复现：

```sh
python3 tests/experiments/archive/run-rpc-crc-bench.py BEFORE_FULL_BINARY_DIR AFTER_BUILD OUTPUT
LD_LIBRARY_PATH=AFTER_BUILD:LIBAIO_LIB AFTER_BUILD/kyte_spdk_mixed_bench
```

旧基线是 `/tmp/kytestore-pre-rpc-crc` 的临时产物，路径和 SHA 在 provenance 中记录；
它不能只用当前 HEAD 重建，因为多轮实现尚未提交。

## 后续归因

历史 -16.2% 的五轮复测、当前控制变量实验和分层证据已补充到
[IO 分层与性能归因](io-layer-performance.md)。历史记录保留，不用后续结果改写当时样本。
