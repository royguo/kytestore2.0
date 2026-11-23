# ChunkServer metrics 第一版验证

2026-11-17；基线 `main` / `aff76b80c418c635d5ebea9f741352868b374512` 的既有 dirty worktree。
改动前快照 `/tmp/kytestore-metrics-baseline-0f2n_533/source.tar.gz`；未提交或推送。
当前生产/测试源码哈希见 [sources.sha256](sources.sha256)，二进制与依赖出处见
[provenance.json](provenance.json)。历史结果未重写。

| 验证 | 结果 / 文件 |
|---|---|
| Debug Photon/SPDK + fault | 41/41；[debug-cases.csv](debug-cases.csv) |
| Release Photon/SPDK，无 fault | 38/38；[release-cases.csv](release-cases.csv)、[release-ut.log](release-ut.log) |
| 最终构建依赖收拢后 Release | metrics 2/2、模块边界 1/1；[metrics](release-metrics-final-cases.csv)、[modules](release-modules-final-cases.csv) |
| 最小 Release，system allocator | 10/10；[minimal-cases.csv](minimal-cases.csv) |
| 最终 Debug 清空 gcda 后，仅完整 UT | 41/41；[coverage-cases.csv](coverage-cases.csv)、[coverage-ut.log](coverage-ut.log) |
| 自有生产源码行覆盖率 | **4655/4927 = 94.48%**；函数 96.6%，分支 56.9%；[coverage.txt](coverage.txt)、[summary.json](summary.json) |

最终调整将 owner/线程 reporter 放入 ChunkServer runtime，编码库不再依赖 Photon runtime；
C++ 实现内容未改变。覆盖率完整回归及 Release 的 metrics/模块边界均在该调整后重新执行。
未把测试或生成的 Protobuf C++ 代码纳入自有生产代码覆盖率，未混入 benchmark/chaos 计数。
完整 HTML、逐行 JSON 在 `/tmp/kytestore-metrics-final-coverage/`。

## 实际链路证据

[metrics-process.log](metrics-process.log) 对应真实 ChunkServer 子进程，验证：

- 独立 Snappy 解压与 Protobuf 解码；标准 Content-Type/Encoding/Version/User-Agent，标签排序。
- 503、429 重试的请求体和时间戳不变，尊重数字 Retry-After；响应超时期间纯 C SDK 仍完成 IO。
- 发送队列最大 4 份，接收端持续失败期间日志与本地抓取继续更新；400 不无限重试。
- 修改周期后按新截止时间打印；非法多参数更新保持原配置；无 URL 时只记录本地日志/抓取。
- 正常关闭发送正确的 stale NaN 位模式；自签 CA 的 HTTPS 正向链路。
- **Prometheus 2.42.0+ds-5+deb12u1** 的真实 `/api/v1/write` 接收，PromQL 查询返回非空
  `kytestore_chunkserver_io_bytes_total{instance="test-node",operation="append"}` 且数值大于零，
  并存在对应 histogram bucket；独立 pull 模式 `up{job="test-pull"}=1`。

[metrics-unit.log](metrics-unit.log) 还覆盖固定桶累计值、真实 RPC 计数、编码大小上限、
全局预算实际耗尽时的编码失败与恢复、启动错误清理。
[summary-log-sample.log](summary-log-sample.log) 保留同周期 seq 关联的日志样例。
startup_process 核对所有 `kyte-` helper 的实际 affinity；Client.so 的实际动态依赖不含
curl、Snappy、Protobuf，符号边界测试也通过。

## 构建与重跑

本机依赖：Photon `/tmp/kytestore-client-deps/photon-build`、SPDK `/tmp/kytestore-spdk-deps`，
Protobuf 3.21.12 compiler/dev/runtime 下载并解包到 `/tmp/kytestore-metrics-deps/root`，
系统 Snappy 1.1.9、libcurl 7.88.1。没有全局安装/覆盖系统包。

```sh
env LD_LIBRARY_PATH=/tmp/kytestore-metrics-deps/root/usr/lib/x86_64-linux-gnu \
  LIBRARY_PATH=/tmp/kytestore-hardening:/tmp/kytestore-client-deps/install/lib \
  cmake -S . -B /tmp/kytestore-metrics-coverage -G Ninja \
  -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=ON -DKYTE_BUILD_BENCHMARKS=OFF \
  -DKYTE_ENABLE_PHOTON=ON -DPHOTON_ROOT=/tmp/kytestore-client-deps/photon-build \
  -DLIBAIO_LIBRARY=/tmp/kytestore-client-deps/install/lib/libaio.so \
  -DKYTE_ENABLE_SPDK=ON -DSPDK_ROOT=/tmp/kytestore-spdk-deps \
  -DKYTE_ENABLE_FAULT_INJECTION=ON -DKYTE_ENABLE_COVERAGE=ON \
  -DProtobuf_INCLUDE_DIR=/tmp/kytestore-metrics-deps/root/usr/include \
  -DProtobuf_LIBRARY=/tmp/kytestore-metrics-deps/root/usr/lib/x86_64-linux-gnu/libprotobuf.so \
  -DProtobuf_LITE_LIBRARY=/tmp/kytestore-metrics-deps/root/usr/lib/x86_64-linux-gnu/libprotobuf-lite.so \
  -DProtobuf_PROTOC_EXECUTABLE=/tmp/kytestore-metrics-deps/root/usr/bin/protoc

# Choose an output directory that does not already exist.
env LD_LIBRARY_PATH=/tmp/kytestore-metrics-deps/root/usr/lib/x86_64-linux-gnu \
  LIBRARY_PATH=/tmp/kytestore-hardening:/tmp/kytestore-client-deps/install/lib \
  KYTESTORE_TEST_PROMETHEUS=/tmp/kytestore-metrics-deps/root/usr/bin/prometheus \
  python3 tests/ut/run_coverage.py --build-dir /tmp/kytestore-metrics-coverage \
  --output /tmp/kytestore-metrics-coverage-repeat --gcovr /tmp/kyte-coverage-venv/bin/gcovr
```

Release 使用 `CMAKE_BUILD_TYPE=Release`、fault/coverage OFF；最小构建关闭 Photon/SPDK，
不依赖新的协议/HTTP 库。真实 Prometheus 联调通过环境变量显式启用，普通 metrics UT 使用
本地可控接收端，不要求用户部署 Prometheus。

本轮没有实现 AdminServer 或整套可观测能力，也没有新做真实 NVMe/网络性能 A/B。
队列和编码尺寸有界；native/C 库预留仍不是 RSS 硬上限；慢日志设备的阻塞治理留待后续。
