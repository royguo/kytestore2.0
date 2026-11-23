# ChunkServer AIO 可靠性验证 — 2026-11-18

基线 `main@09ffb3f56b1cdcbf1b39db9eea8cbad06da779a0` 加本轮改动。
`provenance.json` 保存构建配置、实际二进制 SHA、CPU/cgroup/挂载点；
`sources.sha256` 标识被验证的源码、测试和构建脚本。完整分析见
[可靠性报告](../../../../docs/discussion/chunkserver-reliability.md)。

| 验收 | 结果 |
|---|---|
| Debug / Photon + SPDK / fault injection | 47/47 |
| Release / Photon + SPDK / 无 fault、无 coverage | 44/44 |
| 最小 Release / 无 Photon/SPDK | 11/11 |
| 干净 UT-only 自有生产代码行覆盖率 | 5683 / 5998 = 94.75% |
| 函数 / 分支覆盖率 | 96.2% / 58.3%；90% 门槛针对行 |
| SPDK AIO chaos，3 组种子 | 完整执行，3 组均 `availability_gaps`，退出 1 |

混沌的非零结果是验收结论：设备无完成回调时，健康 Chunk 请求 Busy，SIGTERM 2 秒内不能排空。
强杀并重启后的内容校验通过。没有将此缺陷改成跳过或 PASS。

## 原版本复现

`baseline-observations.jsonl` 保存六类原始结果；`baseline-logs/` 保存对应服务日志。
交换 Sealed Chunk 两个完整数据页后，旧版本 Read 返回 0，但 SHA256 从
`f4dda53dc0c9d72b81e507dcbaef8657a6fb47cab9d6901bfe8fae2684fd0d55` 变为
`d5a6be38dc2317fab930b712367288f37885504d00ac5c31e29d9bd23c758efc`，内容恰为交换顺序。
其他复现为丢 journal 空目录启动/删除 ID 重建、Broken 删除后状态不一致、满 journal 恢复失败、
容量配置变化误标 Broken、全零后缀回退没有诊断标志。
另在最终审查中复现文件后端的未经 Trim 空洞被成功返回零值；`file-hole-regression.json` 保存修复前后对比。
该项由最终统一 UT 的实际 punch-hole、未分配/已分配零页与重启读回覆盖，删除了零页 CRC 合成逻辑。
临时原始镜像与探测脚本保留于 provenance 指定的 baseline_probes 路径。

## 新版本混沌

种子 `20261118/20261119/20261120`，每轮 72 条场景记录，共 216 条：
108 次返回错误/延迟/预算/网络注入试验（每轮 16 个强制命中站点 + 20 个概率试验），
78 次请求/生命周期边界 SIGKILL，以及固定损坏回归、CPU 竞争、并发读写删除、flush 延迟和无完成事件。
每轮并发场景为 8 worker / 16 Chunk，另有一个 Sealed 见证。

成功 Read 和重启后的可读前缀均独立逐字节比对；78 个随机崩溃样本的 ACK 丢失字节累计为 0。
人工清零尾页场景刻意制造数据丢失并检查回退标志，不能混入“ACK 无损”统计。
健康见证保持可读、Deleted 没有复活、非删除请求没有制造 Deleted；请求结束后 inflight 归零。
受管预算收紧触发真实分配拒绝，部分已预留资源的 Read 仍能成功；DMA 分配注入返回 OutOfMemory。
没有进行内核 OOM-kill 或全机内存压力测试。

`round-*/results.json`、`events.jsonl` 是完整记录；`fault-hits.jsonl` 从服务日志提取实际命中，
`plans.json` 保存每进程命令和计划。`hang/` 保存无完成事件前后的服务日志及完整 OpenMetrics。
全部启动日志、原始预期输入字节位于 `/tmp/kyte-reliability-aio-frozen/`，属临时产物。
成功执行后测试程序已清理自己的 AIO 镜像，不清理日志与 oracle。

## 覆盖率说明

`coverage/` 保存最终汇总、逐文件结果和 manifest。先清空所有 gcda，仅运行统一 UT；混沌进程使用
独立 GCOV_PREFIX，没有拿混沌补覆盖率。调试期间曾遇到 benchmark 旧 gcno 与共享 inline 函数新行号冲突；
`run_coverage.py` 已改为先构建所有目标，最终重新清空计数并运行全套 UT，没有忽略合并冲突或复用旧覆盖率。
调试期间也发现重编译与测试启动并发会暂时使可执行文件不可用；最终矩阵使用独立冻结的 chaos 二进制，
记录同一 SHA，未将该次工具并发失败当作产品故障或最终有效运行。

## 复现

```sh
export LIBRARY_PATH=/tmp/kytestore-hardening:/tmp/kytestore-client-deps/install/lib
export LD_LIBRARY_PATH=/tmp/kytestore-metrics-deps/root/usr/lib/x86_64-linux-gnu
export PYTHONDONTWRITEBYTECODE=1
cmake --build /tmp/kytestore-scale-hardening-debug --target chunkserver_chaos kytestore_ut -j4
GCOV_PREFIX=/tmp/kyte-chaos-profiles python3 tests/chaos/run.py chunkserver \
  --build-dir /tmp/kytestore-scale-hardening-debug \
  --backend spdk-aio --data-dir /data00/your-existing-scratch-directory \
  --seed 20261118 --trials 20 --rounds 3 --output /tmp/kyte-aio-chaos-repeat
# This run expects exit code 1. Check both the exit code and availability_gaps in results.json.
python3 tests/ut/run_coverage.py --build-dir /tmp/kytestore-scale-hardening-debug \
  --output /tmp/kyte-reliability-coverage-repeat --gcovr /tmp/kyte-coverage-venv/bin/gcovr
```

本轮为 `/data00` → ext4 → 来宾 virtio 的 SPDK AIO，实际核验 O_DIRECT；不是 NVMe 直通、断电或
数小时长稳认证。78 次崩溃零 ACK 丢失不能推导生产极低概率丢失率。页 CRC 上下文增加的性能影响未做本轮 A/B。
