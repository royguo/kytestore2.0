# DMA 请求页回归证据 — 2026-11-18

基线 `main`: `96dd806528ced36626627042e2caf1ccb7f7a4be`，加本轮读写 DMA 改动。
`sources.sha256` 标识实际验证的 183 个自有源码/测试/构建脚本；`provenance.json` 保存配置和二进制 SHA256。
新网络向量 recv/send 优化后的最终结果如下：

| 检查 | 结果 |
|---|---|
| Debug / Photon + SPDK / fault injection / 干净覆盖率 | 47/47 |
| Release / Photon + SPDK / 无 fault injection、无 coverage | 44/44 |
| Release / Photon、SPDK 关闭 / system allocator | 11/11（1 个统一 UT CTest） |
| 已安装 Client 库 / 外部纯 C + C++17 SDK 消费者 | 1/1 真实进程测试 |
| 随机故障返回 + 关闭重开恢复 | seed=20261118，100/100 |
| 行覆盖率 | 5633/5940 = 94.83% |
| 函数 / 分支覆盖率 | 96.3% / 58.4%；90% 门槛针对行 |

覆盖率 runner 先删除所有旧 gcda，只运行统一 `kytestore_ut`，覆盖自有已编译 src/include/tools。
未排除生产错误路径或 NVMe 代码；第三方和测试源代码不计入分母。未把 chaos 或 benchmark 拼入覆盖率。
完整 HTML/逐行 JSON 是临时产物：`/tmp/kyte-dma-coverage-vector/`；摘要、完整文件级报告与 manifest 在此归档。

`debug.log`、`release.log` 和 results.csv 含全部用例结果；`cases/` 保存本轮关键路径详情。
`minimal-cases.log` 展示最小构建内的 11 个用例；`consumer.log` 包含安装、链接和外部进程验收。
`chaos-trace.csv` 保存每轮 seed、故障点、返回码及恢复结果。该随机试验使用文件后端的故障返回/重开，
不等价于真实断电；全量 UT 另包含既有 SIGKILL 恢复和 SPDK malloc/AIO 子进程测试。

## 新增/调整验证

- 缓存/无缓存两种模式下完整页 RPC Append/Read 的 page/staging copy 计数均为 0；二进制内容、任意 offset、跨 DMA 块读写正确。
- 整请求配额耗尽 Busy、单请求超过总容量 RequestTooLarge、真实进程预算 OOM、`memory.dma` 中途失败：无部分借用泄漏、无状态变更，可重试复用连接。
- 最后一个请求字节 CRC 错误不触发 SPDK 写；997 字节分片发送、17 字节后断开、缺少 body 超时均释放页。
- Read 保留旧尾页内容，随后 Append/Delete 不改变已借出的结果；后段页 CRC 失败时不发成功头/部分内容。
- 慢接收者和 Stop 释放借用；有借用时 Close 返回 Conflict。独立 IO 深度为 1 时可观察等待队列，pending 峰值不超过 1。
- 配置/env/CLI 优先级、32 位溢出、物理页与块开销校验、内存规划；新增指标的 OpenMetrics 与真实 Prometheus Remote Write 验收。
- 模块边界检查确认共享 Client 不依赖 Server/存储实现；公开 SDK/C ABI 保持不变。

## 复现入口

```sh
export LIBRARY_PATH=/tmp/kytestore-hardening:/tmp/kytestore-client-deps/install/lib
export LD_LIBRARY_PATH=/tmp/kytestore-metrics-deps/root/usr/lib/x86_64-linux-gnu
export KYTESTORE_TEST_PROMETHEUS=/tmp/kytestore-metrics-deps/root/usr/bin/prometheus
cmake --build /tmp/kytestore-scale-hardening-release -j4
/tmp/kytestore-scale-hardening-release/kytestore_ut
python3 tests/ut/run_coverage.py \
  --build-dir /tmp/kytestore-scale-hardening-debug \
  --output /tmp/kyte-dma-coverage-repeat \
  --gcovr /tmp/kyte-coverage-venv/bin/gcovr
```

输出目录必须新建。构建选项/依赖目录以 provenance 为准；临时目录不保证长期保留。
不对真实 NVMe、跨机网络、挂死设备或长期吞吐作验收声明；性能结果及内存代价见
[单独的五轮对照](../../../benchmarks/results/2026-11-18-dma/README.md)。
