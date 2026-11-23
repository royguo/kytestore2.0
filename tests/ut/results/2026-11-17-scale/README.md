# 2026-11-17 Chunk 规模加固验收

最终代码完成冷打开错误分类后重新构建、重新清空覆盖率计数验证：

| 构建 / 检查 | 结果 |
|---|---|
| Debug，Photon + SPDK + fault injection | 43/43 |
| Release，fault injection / coverage 关闭 | 40/40 |
| 无 Photon / SPDK，system allocator | 10/10 |
| 安装后的独立 C / C++17 SDK 消费者 | 1/1 |
| 自有生产代码行覆盖率 | 5325 / 5634 = 94.52% |
| 函数 / 分支覆盖率 | 96.5% / 57.8% |

覆盖范围为编译的自有 `src/`、`include/`、`tools/`，不含第三方和测试源码；仅完整 UT，
没有混入 chaos 或 benchmark 的计数。`manifest.json` 中 HEAD 是改造前父提交
`65ad692a3cadef37f40f8f5cdcb44eeb03934d1b`，二进制 hash 属于本轮未提交工作树。
`source-files.sha256` 记录本轮修改/新增、实际参与构建的源码与测试文件；删除的旧
`src/chunkserver/spdk_shutdown.h` 由提交 diff 记录。完整覆盖率 HTML / JSON 保留在
`/tmp/kyte-scale-coverage-cold-fix/`。

关键验证：

- 32 个空 SPDK Blob 恢复读取 **0 个数据页**；有写入历史、Trim 空洞和首写标记中断仍走安全扫描。
- SPDK AIO 恢复测试 phase 0 使用 `_exit(0)`，跳过析构、正常关闭和最终 checkpoint；随后两次重启验证状态、
  尾部恢复、删除重试及未 Trim 数据。该测试不是物理断电测试。
- 50 个文件 Chunk、`NOFILE=32`、cache=4 可以恢复与读取；resident / peak 保持 4，扫读产生 46 次淘汰。
- 真正耗尽 FD 后，启动恢复失败不生成 Broken；服务时冷 Read / Append 失败也不改变健康 Chunk 的状态或长度。
- SPDK cache=4、DMA depth=1 时并发持有全部 pin，新操作返回 Busy；排空后重试成功；删除最终释放全部缓存句柄。
- Blob open / close / 首写标记故障保留错误码，无数据 IO 的失败可重试；实际数据读写故障仍隔离。
  Close 失败/异常保留所有权并恢复 LRU，后续 Close 可重试；Delete 后 flush 失败也可重试。
- 同一连接重复读取 Trim 区域返回 CRC 错误，仍可读取其他区域、Seal；非零损坏与异常最后数据页仍隔离。
- Client preparing 与 completing 都占请求数、字节额度；超预算的 Read 不调用 allocator，慢调用线程不会提前释放额度；
  正常完成、拒绝、超时和关闭后统计归零。
- 真实 Prometheus Remote Write / PromQL、OpenMetrics 和模块依赖边界检查通过；实验工具也能构建。

修正两个测试夹具问题：metrics backpressure 阶段必须等待本阶段新增 queue-skips，不能复用上阶段累计值；
64 MiB SDK 数据生成移到连接之前，避免覆盖率构建的 CPU 耗时触发既有五秒连接 idle timeout。
没有放宽生产 timeout；SDK 长闲置连接治理仍列入下一阶段。

复现完整覆盖率（依赖路径是本机已安装依赖）：

```sh
env LIBRARY_PATH=/tmp/kytestore-hardening:/tmp/kytestore-client-deps/install/lib \
    LD_LIBRARY_PATH=/tmp/kytestore-metrics-deps/root/usr/lib/x86_64-linux-gnu \
    KYTESTORE_TEST_PROMETHEUS=/tmp/kytestore-metrics-deps/root/usr/bin/prometheus \
    python3 tests/ut/run_coverage.py \
    --build-dir /tmp/kytestore-scale-hardening-debug \
    --output /tmp/kyte-scale-coverage-new-run \
    --gcovr /tmp/kyte-coverage-venv/bin/gcovr
```

性能见 [原始结果与对比](../../../benchmarks/results/2026-11-17-scale/README.md)，
后续安排见 [规模加固计划](../../../../docs/discussion/chunk-scale-hardening.md)。
