# /data00 SPDK AIO 对照 — 2026-11-18

复现时将 `KYTE_TEST_DATA` 设为支持 direct I/O 的可写测试盘目录。

本轮采用 SPDK AIO 测量整条链路。malloc 后端用于快速单测和隔离 CPU、内存成本。
统一基准驱动已按此调整默认后端，并要求明确指定实际存储目录。

## 测量对象与证据

- 旧版：`96dd806528ced36626627042e2caf1ccb7f7a4be`。只移植 AIO 基准入口，没有修改旧生产数据链路。
- DMA 版：`a9b0542474ff4ecb4dfb76f05d2d710c0e84fa59` 加相同 AIO 基准入口。
  两版 harness 除计时区外的四个既有 DMA 指标输出外一致；本轮没有修改生产协议、存储或分配器。
- Release，coverage/fault injection OFF。实际解析的 Client 库、二进制/源码 SHA、构建参数和所有命令随结果保存。
- 镜像创建在 `$KYTE_TEST_DATA/` 的独立临时子目录。
  当前挂载为 `/dev/vdb`、ext4、`virtio_blk`。132 场运行全部检查了 SPDK 实际打开的镜像 fd 带 `O_DIRECT`。
- 每轮使用新镜像，先 posix_fallocate；创建/预分配/格式化/Chunk 创建在计时区外，首次写入的 extent 转换、
  首次写标记持久化、默认准入及重试成本仍计入。O_DIRECT 绕过来宾页缓存，不排除宿主机/设备缓存。
- SDK → C ABI → ClientCore → TCP loopback → RPC → ChunkFS → SPDK Blobstore → AIO → ext4/virtio。
  此实验不是 NVMe PCIe 直通，不证明宿主物理盘型号或已达到设备极限。

每个场景一轮预热、五轮正式运行；baseline/DMA 交替先后，全部串行，不与本轮编译、UT 混跑。
绑核 `14,16,18,20,24,26,28,30`，owner 为 14；没有独占 CPU/磁盘。
4–128 KiB 每个读/写阶段 64 MiB，大 IO 每阶段 256 MiB。
132 场包含 22 场预热和 110 场正式测量；正式读写累计校验 25 GiB 逻辑数据，所有读取内容及 offset 校验通过。

## 吞吐

单位 MiB/s，箭头为旧版 → DMA 版；百分比为五轮中位数之比。

| 负载 | Append | Read |
|---|---:|---:|
| 4 KiB / 8 channels / 8 Chunks | 40.35 → 39.95 (-0.98%) | 44.00 → 46.03 (+4.60%) |
| 8 KiB / 8 channels / 8 Chunks | 74.13 → 73.83 (-0.40%) | 83.77 → 85.89 (+2.52%) |
| 16 KiB / 8 channels / 8 Chunks | 140.47 → 139.62 (-0.61%) | 161.97 → 166.46 (+2.77%) |
| 32 KiB / 8 channels / 8 Chunks | 256.49 → 245.72 (-4.20%) | 204.91 → 216.06 (+5.44%) |
| 64 KiB / 8 channels / 8 Chunks | 443.48 → 435.41 (-1.82%) | 178.97 → 184.33 (+2.99%) |
| 128 KiB / 8 channels / 8 Chunks | 526.86 → 581.81 (+10.43%) | 174.64 → 174.51 (-0.08%) |
| 64 KiB / 2 channels / 32 Chunks | 157.61 → 158.16 (+0.34%) | 210.11 → 215.87 (+2.74%) |
| 64 KiB / 32 channels / 32 Chunks | 525.24 → 553.98 (+5.47%) | 176.17 → 174.96 (-0.68%) |
| 1 MiB / 2 channels / 8 Chunks | 217.14 → 220.56 (+1.58%) | 178.87 → 178.89 (+0.01%) |
| 16 MiB / 2 channels / 2 Chunks | 216.90 → 224.78 (+3.63%) | 178.74 → 178.50 (-0.14%) |
| 64 MiB / 2 channels / 1 Chunk | 221.15 → 228.06 (+3.13%) | 176.59 → 176.38 (-0.12%) |

4–64 KiB / 8 channels 的写中位数均有小幅下降（0.4%–4.2%）；读中位数提升 2.5%–5.4%。
128 KiB 写提升 10.4%。同样 64 KiB 改成 2/32 channels 后，写分别 +0.3% / +5.5%。
因此本轮支持“小 IO 写可能被额外开销抵消”，不能将 64 KiB 当作通用切换阈值，也不能推广到读。
单轮波动不小，例如 32 KiB 写配对变化为 -6.2%、+8.2%、-4.2%、-12.1%、+1.6%；完整逐轮数据保留。

实际 AIO 的大 IO 收益远小于此前 malloc 测量：1 MiB 写 +1.6%、16/64 MiB 写 +3.6%/+3.1%，
大 IO 读基本持平。不能将内存模拟器的提升幅度当作实际存储收益。
16/64 MiB 单轮仅 16/4 次调用，其 P99 接近样本最大值，不用于生产尾延迟承诺。

## 复制、IO 时间与限流

64 KiB / 8 channels，每阶段 64 MiB，五轮中位数：

| 应用计数 | 旧版 | DMA 版 |
|---|---:|---:|
| Append page_copy_bytes | 79.906 MiB | 9.928 MiB |
| Read page_copy_bytes | 64.062 MiB | 0.062 MiB |
| 两种操作 staging_copy_bytes | 0 | 0 |

64 MiB 请求、每阶段 256 MiB 时：写 page copy 256.051 → 0.024 MiB，读 256.008 → 0.008 MiB。
剩余为尾页快照/前缀处理；计数不包含 TCP 内核、AIO/虚拟化/设备内部所有可能的复制。

在有足够样本的 64 KiB / 1 MiB 测试中，backend_io 累计时间占采样 Chunk 阶段约 95%–99%。
该比例是 Chunk 内部的嵌套计时比例，不是完整请求端到端占比，也不能直接当作设备忙碌率。
结合大 IO 读吞吐集中在 176–179 MiB/s 这一观测，推断当前存储完成路径比 payload memcpy 更影响吞吐；
尚未把 ext4、io_submit、virtio、宿主限速和设备耗时单独拆开。
16/64 MiB 组默认 1/64 采样不足，阶段时间为零不代表没有 IO 或耗时为零。

正式测量合计 236 次 Busy 重试，耗时已计入吞吐/延迟，最终均成功并读回正确内容：

| 场景 | 旧版 Busy | DMA 版 Busy |
|---|---:|---:|
| 64 KiB / 32 channels：Append | 138 | 32 |
| 16 MiB / 2 channels：Append | 3 | 20 |
| 16 MiB / 2 channels：Read | 33 | 10 |

DMA 请求池拒绝计数为 0，未观察到 IO 错误或 OOM，数据 IO pending 峰值不超过配置的 32。
本轮没有导出每次 Busy 的细分准入原因，不把它们全部归因于某个阈值。
当前 10 ms 目标 / 50 ms oldest-request stall 门槛与合法大 IO 的耗时存在张力，后续应结合 reason 指标验证。
本轮比较包含全部 DMA 改造和其调度/准入影响，并非只切换 memcpy 的因果实验。

`comparison/manifest.json` 还保存每场启动前至关闭后的 vdb 块计数，两版各观察到约 8.30 GiB 读、8.39 GiB 写。
这些是整个来宾块设备的计数，包含准备/关闭及其他活动，只作为实际块 IO 的旁证，不用于计算基准带宽。

## 正确性与后续标准

[独立验证记录](../../../ut/results/2026-11-18-aio/README.md) 覆盖纯 C/C++ SDK、六种操作、内容校验、
正常重启、SIGKILL 恢复、尾部回退、footer 损坏、孤儿、丢失映射及错误返回。
另验证默认 AIO、真实 O_DIRECT、拒绝覆盖已有文件、超大镜像在分配前拒绝，以及 file/malloc 入口的快速功能回归。
性能镜像在运行后自动删除；两个恢复测试镜像保留在记录的临时路径，便于检查。

下一轮优先分解 AIO 提交/完成、轮询 CPU 和准入拒绝原因，再评估 IO batch/depth 与小 IO CPU 路径。
持续性能验收使用 AIO 实际存储目录，独立的 malloc 实验必须明确标注目的和测量边界。

## 复现

`baseline-benchmark.patch` 是只修改旧基准入口的零上下文补丁，可用 `git apply --unidiff-zero` 应用于上述旧 SHA。
`baseline-configure.json` 保存本机精确 CMake 参数；依赖路径和临时工作树需在复现环境中准备。
两版都需关闭覆盖率/故障注入，且加载各自的 Client 库。

```sh
python3 tests/benchmarks/results/2026-11-18-aio/compare.py \
  --baseline /tmp/kyte-spdk-aio-baseline-build \
  --build /tmp/kytestore-scale-hardening-release \
  --data-dir "$KYTE_TEST_DATA" \
  --output /tmp/kyte-aio-repeat --trials 5
```

输出目录必须是新的；data-dir 是预先存在的专用 scratch 根目录，驱动只删除自己创建的临时子目录。
