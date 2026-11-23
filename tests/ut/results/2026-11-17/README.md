# 2026-11-17 验证记录

单一 `kytestore_ut` 二进制，完整 Debug + Photon + SPDK + fault injection 配置：**32/32 通过**。
覆盖率先清空 gcda，仅运行 UT，**不合并随机混沌或 benchmark**。

| 指标 | 实测 |
|---|---|
| 自有生产代码行 | 3508 / 3742 = **93.75%**（gcovr 一位小数显示 93.7%） |
| 函数 | 530 / 548 = 96.7% |
| 分支 | 4154 / 7647 = 54.3% |
| 90% 行门槛 | 通过 |
| Release / SPDK | 同一 UT 入口内 29 个用例，通过 |
| Release / 仅文件后端 | 同一 UT 入口内 24 个用例，通过 |
| 基础 / 无 Photon/SPDK / system allocator | 8 个用例，通过 |
| 安装后独立纯 C / C++17 消费者 | 通过 |

范围为编译的自有 `src/`、`include/`、`tools/`；包含 NVMe 路径、CLI 和未覆盖的错误路径。
不包含第三方和测试源代码。90% 指行覆盖率，**分支覆盖率尚未达到 90%**。
SPDK 在本机只验证 malloc/AIO 镜像，没有物理 NVMe 测试。

- [逐用例日志](ut.log)、[CSV](cases.csv)
- [覆盖率摘要](summary.json)、[逐文件报告](coverage.txt)、[命令与二进制 SHA](manifest.json)
- [正常 SPDK Release](release-spdk.log)、[文件 Release](release-file.log)
- [基础构建](minimal.log)、[安装消费者](installed-consumer.log)

完整 HTML/逐行 JSON 临时产物：`/tmp/kytestore-coverage-verified/`。
复现入口见 [测试指南](../../../README.md)，使用独立的新 coverage build 目录。
