# 2026-11-17 元数据容量治理验收

| 验证 | 结果 |
|---|---:|
| Debug，Photon + SPDK + fault injection | 45/45 |
| Release，fault injection / coverage 关闭 | 42/42 |
| 无 Photon / SPDK，system allocator | 11/11 |
| 独立安装后 C / C++17 SDK 消费者 | 1/1 |
| 自有生产代码行覆盖率 | 5459 / 5769 = 94.63% |
| 函数 / 分支覆盖率 | 96.4% / 58.1% |

覆盖率来自清空 gcda 后的完整 UT，不混入 benchmark / chaos；范围包含已编译自有
`src/`、`include/`、`tools/`，不含第三方和测试代码。`manifest.json` 的 HEAD 是父提交
`012a24500e4ffd8ac39e00c457ff2e21dd820890`，binary hash 属于本轮最终工作树。
`source-files.sha256` 记录参与本次构建的修改/新增源码、测试和构建声明。
完整 HTML / JSON 在 `/tmp/kyte-metadata-coverage-split-final/`，本目录保存摘要、配置和原始验收日志。

新增及扩展验证：

- 元数据节点、bucket、deque 计费与回收；Preparing / Deleted 占额度，失败 Create 复用槽位。
- 目录额度不足先于物理 Create；Prepare 成功后，即使全局预算耗尽也能无分配发布。
- 全局 OOM 和局部 MetadataLimitExceeded 返回不同代码；已存在记录的更新不新增目录额度。
- Client → RPC Server 的 Create 传回状态 31，指标保留该错误；同连接已有数据 Read 成功。
- checkpoint 条数/字节超过限额、全局 OOM 时启动失败，不回退更小的旧快照、不追加 Broken。
- 完整候选建立后的 footer CRC 错误、重算 CRC 的重复 ID 均拒绝；原输出和 info 不变，候选分配归还。
- 没有 checkpoint 的 journal-only 回放也遵循记录上限；用足够额度重新启动恢复完整目录。
- 满额后已有数据 Append、Seal、Delete、checkpoint 和后续恢复继续通过。
- SPDK locator 共享预算，Deleted locator 继续占名额；AIO 枚举途中配额失败关闭 iterator、归还所有 locator，Close 幂等。
- 真实 Prometheus Remote Write / 查询、OpenMetrics 和定期 metadata 汇总日志通过。
- 最大标签/计数 fixture 仍满足既有 256 KiB 编码上界；模块边界和实验目标构建通过。

修正一个既有 metrics 集成夹具竞态：上报周期从 3 秒缩到 1 秒后，旧快照可能立即超过
新的三周期 freshness 窗口而短暂返回 503。此处只等待新快照、最长 3 秒；其他 HTTP 校验
保持不变，持续 503 仍失败。没有放宽生产端 freshness 或 timeout。

复现命令与依赖路径：

```sh
env LIBRARY_PATH=/tmp/kytestore-hardening:/tmp/kytestore-client-deps/install/lib \
    LD_LIBRARY_PATH=/tmp/kytestore-metrics-deps/root/usr/lib/x86_64-linux-gnu \
    KYTESTORE_TEST_PROMETHEUS=/tmp/kytestore-metrics-deps/root/usr/bin/prometheus \
    python3 tests/ut/run_coverage.py \
    --build-dir /tmp/kytestore-scale-hardening-debug \
    --output /tmp/kyte-metadata-coverage-new-run \
    --gcovr /tmp/kyte-coverage-venv/bin/gcovr
```

性能见 [容量与读写对比](../../../benchmarks/results/2026-11-17-metadata/README.md)，
实现和后续边界见 [设计记录](../../../../docs/discussion/metadata-capacity.md)。
