# /data00 SPDK AIO 正确性验证 — 2026-11-18

复现时将 `KYTE_TEST_DATA` 设为支持 direct I/O 的可写测试盘目录。

生产代码基线为 `a9b0542474ff4ecb4dfb76f05d2d710c0e84fa59`；本轮只修改测试入口、驱动与文档。
测试使用 `$KYTE_TEST_DATA/` 下的独立镜像，
当前文件系统为 `/dev/vdb` ext4，经 virtio_blk。二进制 SHA、保留镜像及环境见 `provenance.json`。

| 验证 | 结果与证据 |
|---|---|
| 独立 Server + 纯 C / C++ SDK | 通过；六种操作、二进制读回、多线程调用、正常关闭重启、SIGKILL 后恢复；`process.log` 和 `spdk-process.*/server-*.log` |
| 权威 Chunk 列表与损坏恢复 | phase 0/3/1/2 均通过；容量不足后重开、尾部 CRC 回退并继续追加、footer 损坏、pending seal/delete、孤儿和丢失映射；`recovery.log` 与 `spdk-recovery.*/phase-*.log` |
| SPDK 构建默认 AIO | 不传 backend 的统一驱动实际选择 spdk-aio；检查打开的镜像 fd 带 O_DIRECT，并读回正确；`default-smoke/` |
| 镜像边界 | 已有文件不变且拒绝运行；大于 8 GiB 在创建/预分配之前拒绝；`guards.log` |
| 存储位置必须明确 | SPDK AIO 未提供 data-dir 时拒绝运行，没有创建结果目录；`guards.log` |
| 既有 file / malloc 入口 | 各一次小规模内容校验通过；仅功能回归，不作为存储性能结论；`existing-backends.log`、`regression-*/` |

性能测量单独进行了 132 场（含预热）、25 GiB 正式逻辑读写校验；见
[AIO 对照报告](../../../benchmarks/results/2026-11-18-aio/README.md)。每场都会核验 SPDK 实际打开的 O_DIRECT fd。
两个 128 MiB 逻辑大小的恢复镜像保留在 provenance 记录的位置；临时目录不保证长期保留。
归档只包含日志、指标与命令，不提交镜像。

本轮没有修改生产实现，因此未重复整套 47/44 项回归与全量覆盖率；以上是本次实际执行的检查。
恢复 fixture 的 `_exit` / SIGKILL 不等价于硬件断电。本次没有 NVMe PCIe 直通或跨机网络验证。

复现入口（scratch 根目录须预先存在）：

```sh
python3 tests/ut/run_spdk_process.py \
  /tmp/kytestore-scale-hardening-release/kytestore_chunkserver \
  /tmp/kytestore-scale-hardening-release/kytestore_ut \
  "$KYTE_TEST_DATA"
GCOV_PREFIX=/tmp/kyte-aio-recovery-profiles python3 tests/ut/run_spdk_recovery.py \
  /tmp/kytestore-scale-hardening-debug/kytestore_ut \
  "$KYTE_TEST_DATA"
```

Debug 恢复验证包含既有 fault injection 分支，并把 profiling 数据放到独立目录，
不混入已归档的干净 UT 覆盖率。性能二进制始终关闭 coverage/fault injection。
