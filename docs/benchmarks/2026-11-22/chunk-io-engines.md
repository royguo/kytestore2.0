# ChunkFS 三种 IO 引擎的单机对照

2026-11-22，北京时间。在这台机器上，建议生产镜像继续使用 SPDK AIO。64 KiB 持续负载在 4 个 SDK 并发附近已接近吞吐平台。4 KiB、16 并发长测中，三种引擎都达到约 40 MiB/s 写、39 MiB/s 读。Photon 直接访问文件的优势是这一负载下服务端约占 0.31 个核，两个轮询的 SPDK 配置约占 1 个核。[64 KiB 持续负载和并发曲线](spdk-aio-64k.md) · [4 KiB 持续负载原始数据](../../../tests/benchmarks/results/2026-11-22-chunk-io-engines/sustained-4k-trials.csv)

## 抽象放在哪里

`ChunkFS` 管理物理对象的创建、寻址、Seal、Trim、回收和启动检查。SPDK AIO 和 SPDK io_uring 对这些操作使用同一套 spdk blob 实现，两者的选择放在挂载镜像时，常规 IO 沿用既有的提交与回调路径。直接用 Photon 访问目录改变了对象的命名、分配、恢复和空间回收，适合实现独立的 ChunkFS。三种组合共享 SDK、TCP RPC、Append 回执、页格式和 CRC、状态机、journal 以及 chunk meta checkpoint。[挂载工厂](../../../src/service/chunk_fs_factory.cc) · [SPDK 块设备接口](https://spdk.io/doc/bdev.html)

| 配置 | 物理对象及提交方式 | 选择依据与适用场景 |
|---|---|---|
| `spdk-aio` | 一个镜像内每个 Chunk 对应一个 spdk blob。Photon 磁盘 owner 提交和收割，SPDK AIO bdev 使用 Linux AIO | 生产镜像基线。与 PCIe NVMe 路径共享对象管理和上层语义 |
| `spdk-uring` | 同一套 spdk blob。同一个 Photon owner 运行 SPDK poller，bdev 在读写入队时立即尝试 io_uring 提交 | 保持磁盘格式，单独比较 Linux 提交引擎。此前延后到下次 poll 提交会损失小 IO 性能。本分支补上真实的 FLUSH、严格 direct open 和部分提交计数 |
| `photon-uring` | 目录中每个 Chunk 一个 `O_DIRECT` 文件。常规读写在 Photon owner 上批量调用 `iouring_preadv/pwritev`，对齐的页可原地提交 | 适合评估文件部署及 CPU 成本。目录项操作及显式持久化使用生命周期辅助线程。原来的逐页 libaio 文件实现留作 UT fixture |

目录方案同时改变了文件布局和 Photon 的网络事件引擎。两种 SPDK 方案共用 epoll 网络端，因此 AIO 与 SPDK io_uring 这一对最适合判断镜像提交驱动的收益。本轮所有比较都经过独立 SDK 和正式 CS 进程，均有前台 RPC 与 CRC 开销。此前 Photon 的 359.7 MiB/s 是 8 KiB 直接文件写、QD128 的结果，计量的是文件接口的数据字节。[提交时机实验](io-uring-submit-timing.md) · [直接文件 IO 对照](io-uring-queue-depth.md) · [Photon io_uring 接口](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/iouring-wrapper.h) · [实验 bdev 补丁](../../../cmake/spdk-v25.09-uring.patch)

## SDK 顺序 Append 和 Read

每格为 **Append / Read** 的用户 MiB/s。各 Chunk 内按 offset 顺序写或读，Chunk 间并发。三种引擎的六种运行顺序各用一次，表内分别取六轮中位数。每阶段字节数为该轮全部调用者的合计。吞吐包含 SDK 侧生成或核对数据的时间，单笔延迟只计 SDK 调用区间。[逐轮数据](../../../tests/benchmarks/results/2026-11-22-chunk-io-engines/matrix-trials.csv) · [范围及 P50、P99 汇总](../../../tests/benchmarks/results/2026-11-22-chunk-io-engines/matrix-summary.csv)

| IO 大小 | SDK 并发 | 每阶段 | SPDK AIO | SPDK io_uring | Photon 文件 io_uring |
|---|---:|---:|---:|---:|---:|
| 4 KiB | 1 | 8 MiB | 6.5 / 10.5 | 7.6 / 9.4 | 4.2 / 5.0 |
| 4 KiB | 16 | 32 MiB | 73.6 / 84.0 | 74.3 / 82.8 | 76.8 / 134.6 |
| 64 KiB | 1 | 32 MiB | 76.2 / 98.0 | 78.6 / 103.3 | 58.6 / 66.3 |
| 64 KiB | 4 | 512 MiB | 172.3 / 163.6 | 174.3 / 166.0 | 174.5 / 166.3 |
| 64 KiB | 16 | 512 MiB | 185.4 / 166.7 | 182.7 / 166.9 | 182.0 / 167.2 |
| 1 MiB | 4 | 256 MiB | 233.5 / 176.5 | 232.9 / 176.3 | 229.6 / 176.6 |

64 KiB、4 并发的 SDK P99 分别为 **2.69 / 2.76 ms**、**2.69 / 2.79 ms**、**2.72 / 2.37 ms**。16 并发时分别为 **11.57 / 11.16 ms**、**11.52 / 11.21 ms**、**15.80 / 6.99 ms**。生产 AIO 单独把每个 Chunk 连续写满 128 MiB 后再读回，在 4 至 18 个并发下测得约 168 / 167 MiB/s。建议用长负载的数字规划容量，并按业务 P99 选并发度。[64 KiB 独立进程长测](spdk-aio-64k.md#独立进程复测)

## 4 KiB 持续负载与 CPU

同样使用 16 个 Chunk 和 16 个 SDK 调用者，每人每阶段从 512 笔增加到 8,192 笔，合计从 32 MiB 延长到 512 MiB。三轮循环轮换引擎，每种引擎各占一次第一、第二、第三顺位。CPU 由 CS 进程的用户态与内核态 CPU 时间除以该场景的墙钟时间，包含该轮建 Chunk、两段 IO 和 Seal，SDK 与独立的内核工作线程未计入。[逐轮带宽与 CPU 秒](../../../tests/benchmarks/results/2026-11-22-chunk-io-engines/sustained-4k-trials.csv)

| 引擎 | Append MiB/s | Read MiB/s | Append P99 ms | Read P99 ms | CS 平均占用核数，三轮中位数 |
|---|---:|---:|---:|---:|---:|
| SPDK AIO | 39.94 | 38.66 | 2.94 | 2.97 | 1.00 |
| SPDK io_uring | 40.02 | 38.65 | 2.95 | 2.99 | 0.99 |
| Photon 文件 io_uring | 40.10 | 38.76 | 3.55 | 2.32 | 0.31 |

目录方案在短测中的 134.6 MiB/s 读吞吐延长后为 38.76 MiB/s。持续负载下，它比 AIO 节省约 69% 的 CS 进程 CPU，读 P99 下降约 22%，写 P99 上升约 21%。两种 SPDK 配置均采用默认完成轮询。文件布局、内核执行的工作及 Photon 的等待方式同时变化，测得的 CPU 差额属于整条链路。希望在现有镜像布局下降低 CPU 时，也可单独对照已有 `--spdk-aio-interrupts`。[SPDK 完成通知的单路测量](server-io.md)

## 环境、校验与复现

- 测量版本为分支 `experiment/chunkfs-io-engines` 的 `6a2bde9db060ebd760e8a43ce5200f3bca3bd1e5`，继承开发工作区快照 `9a03baa`。Clang 16.0.6、libc++ 16、Release，SPDK v25.09、Photon `2c70e439`、liburing 2.15。KVM 虚机 32 vCPU，Xeon Platinum 8582C，Linux 5.15.120，`/data00` 为 `/dev/vdb` 上的 ext4。宿主缓存和后端介质未知，PCIe NVMe 直通性能需单独测量。[版本及二进制 SHA-256](../../../tests/benchmarks/results/2026-11-22-chunk-io-engines/run.json)
- 盘 owner 绑定 CPU 8、辅助线程 CPU 16–17，SDK 运行在 CPU 9–15。设备在途上限 32，进程内存预算 1 GiB，派生的连接上限 18。每个并发调用者访问自己的 Chunk，批大小为 1，每人每次等到一个回执。Chunk 指定容量并预分配，负载用 Chunk ID 与请求序号生成可校验、可压缩的数据。服务保留真实 journal、60 秒 checkpoint 以及默认后台任务。普通写按设备 IO 完成确认，生命周期持久化另行执行。三种引擎分时独占本实验的测试负载。
- 主矩阵正式计时为 23:36:22 至 23:43:20，持续 4 KiB 正式计时为 23:44:41 至 23:48:40。两组正式样本合计 1,672,704 笔 Append 和同量 Read，每个方向 28.27 GiB。逐笔核对 Append 的实际 offset、EOF、unique_id 和全部读回字节。每组结束后重启，读回最后一轮的所有 Chunk 并核对 Writable 或 Sealed 状态。另有三次 SIGKILL 后读回测试。实际数据 FD 的 `O_DIRECT` 已检查，两个 uring 进程各观察到一个 ring，AIO 为零。正式期间 CS 业务、服务、传输及 RPC CRC 错误、连接和内存拒绝增量均为零。[SDK 驱动](../../../tests/benchmarks/chunk_io_engine_client.cc) · [服务日志、逐场景计数和重启回执](../../../tests/benchmarks/results/2026-11-22-chunk-io-engines/observations.tar.xz)
- 默认构建 50 项测试通过，实验构建 51 项通过。新增的独立进程用例经 C API 和 SDK 执行 Create、Append、Read、Seal、Trim 和 Delete，随后发送 SIGKILL，分别验证 SPDK AIO 写入后由 SPDK io_uring 重开、反向重开及 Photon 目录原地重开。构建收尾修正了目录引擎设备错误分类和占用指标，又以最终二进制重跑一轮完整矩阵和强退读回。正式表格使用前述测量版本的独立重复样本。[回归日志和最终二进制复测](../../../tests/benchmarks/results/2026-11-22-chunk-io-engines/validation.tar.xz)
- 文件方案按单 Chunk 文件分配和回收，暂时缺少在线孤儿文件对账和每个 store 的物理占用统计。冷句柄的 openat 和 fstat 在 owner 线程同步执行，海量冷 Chunk 的元数据延迟需要单独验证。本轮未逐引擎验收跨副本修复和设备故障注入，也未模拟整机掉电。生产镜像使用 SPDK AIO，两种候选通过实验构建开启。[构建与配置](../../publish/build.md#experimental-storage-engines)

复现时准备一个支持 direct IO 的挂载点、独立的空结果路径和启用实验引擎的 Release 构建。默认绑核同上，可在独立驱动中修改。

```sh
python3 tests/benchmarks/run.py chunkserver --mode io-engines --trials 6 \
  --build-dir "$BUILD" --data-dir "$SCRATCH" --output "$OUT/matrix"
python3 tests/benchmarks/chunk_io_engines.py --build "$BUILD" --scratch "$SCRATCH" \
  --output "$OUT/sustained" --workload sustained-4k --rounds 3
python3 tests/benchmarks/chunk_io_engines.py --build "$BUILD" --scratch "$SCRATCH" \
  --output "$OUT/crash" --smoke
```
