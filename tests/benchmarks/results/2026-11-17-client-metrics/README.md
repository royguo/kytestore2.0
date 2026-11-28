# Client 分层计时与队列监控 A/B

2026-11-17。每目录包含 1 次预热 + 5 次交错试验、4 个完整 variant；每次验证写入/读取数据。
`results.csv` 不含预热，`*-stages.csv` 为分层计时与队列高水位，`provenance.json` 记录命令、CPU 范围与二进制/Client SHA256。
`summary.csv` 为五轮中位数及 P99 范围。[解释报告](../../../../docs/benchmarks/observability.md#client-metrics-performance)。

- before：此前服务端分层版本 `/tmp/kytestore-layers-release` 的完整产物。
- counters/default/all：同一份当前 Release 二进制，Client 采样 0/64/1；服务端均固定 64。
- Release、coverage OFF、fault injection OFF；SPDK malloc、loopback，非物理 NVMe/持久性验收。
- auto-64k/chunks-64k：32 caller × 128 × 64 KiB；chunks-1m：32 × 8 × 1 MiB。每阶段各 256 MiB。
- 所有试验串行、owner CPU 0、客户端 CPU 1–31；正式 Busy retries/DMA waits 均为 0。

复现：将各完整二进制与匹配 `.so` 路径写入 variants JSON（格式见各 provenance），运行：

```bash
python3 tests/experiments/io_layers_ab.py --variants /tmp/variants.json \
  --output /tmp/client-metrics-ab --trials 5 --mode auto --bytes 65536 --iterations 128
```

编译当前版本后也可通过统一 `tests/benchmarks/run.py chunkserver --client-sample-every N ...` 执行单 variant。
旧二进制的参数由原 fixture 决定，不给生产加兼容开关。此次源代码对应尚未提交工作区，父 HEAD 为 aff76b8；
源文件哈希见 `source-manifest.json`，提交时随代码一起保留，禁止用父 HEAD 误认为改造后代码。
