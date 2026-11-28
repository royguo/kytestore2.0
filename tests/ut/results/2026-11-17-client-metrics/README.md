# 2026-11-17 Client 计时与队列监控验证

- Debug：43/43；Release：40/40；无 Photon/SPDK 最小构建：10/10。
- 安装后的独立 C/C++17 SDK 消费者：1/1；20 个 C API 导出，客户端仍不链接 Server/Curl/Protobuf/Snappy。
- 清空 gcda 后，仅完整 UT 的生产行覆盖率 5065/5344 = 94.78%；函数 96.9%，分支 57.8%。
- 真实 Prometheus Remote Write 和服务端/SDK OpenMetrics 抓取及 PromQL 均通过。
- 阻塞与故障验证 Client 排队/聚合/CRC、request/byte 拒绝、read allocator OOM、超时、Shutdown 清理，
  SPDK DMA 池耗尽、poll/resume、writer wait、tail reader wait；阶段与队列均可区分，完成后深度/年龄归零。
- 初轮回归仅因旧集成测试 `<512` 序列断言失败；新增固定队列指标后调整为 `<576`，重新清空计数跑完整 UT。
  最终最大标签/计数 fixture 的服务端文本 211461 bytes，编码容量仍 256 KiB；未靠增加运行时容量通过测试。

`ut.log`/`*-cases.csv` 为最终结果，`summary.json`/`coverage.txt`/`manifest.json` 为干净覆盖率；
完整 HTML/JSON 在 `/tmp/kyte-client-metrics-coverage-final`。SHA 为执行时实际二进制，manifest 的 HEAD 是父提交，
不是未经提交改造的代码 SHA。性能另见 [本轮报告](../../../../docs/benchmarks/observability.md#client-metrics-performance)。
