# 单路 4 KiB Append 的服务端 IO 延迟

默认轮询时，从 spdk blob 提交到回调，累计耗时的 **94.8%** 落在客户机块请求下发到完成之间。9,216 笔中有 9,209 笔在这个 blob IO 窗口内没有发生磁盘 owner 的 Linux 线程切出。这些请求的后端 P50 仍有 356.9 µs。服务端的提交、设备等待、取完成和请求协程恢复可以逐笔核对。[逐笔结果](../../../tests/benchmarks/results/2026-11-22-server-io/policy-io.csv.gz) · [分位数与调度统计](../../../tests/benchmarks/results/2026-11-22-server-io/policy-summary.json)

## 测量条件

- 2026-11-22 北京时间 18:19:52–18:21:17 比较轮询和完成通知，18:23:39–18:25:00 比较两种 owner 绑核位置。每组实验六轮轮换顺序，每种条件每轮 1,536 笔，另行跑了采集链路预检。两组正式实验共 110,592 次 Append。每笔核对返回的 offset、EOF，每个实例都在写完及重启后逐字节读回，72 次重启校验通过。[版本、二进制 SHA-256 与逐轮时间](../../../tests/benchmarks/results/2026-11-22-server-io/run.json)
- 本地 `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` 加工作区改动。Release，Clang 16.0.6 + libc++ 16，jemalloc，SPDK v25.09，Photon 提交 `2c70e439`，wire v15。关闭故障注入与覆盖率。独立 SDK 与生产 ChunkServer 通过 loopback TCP 通信。单个预分配的 Writable Chunk，单连接、单生产者、QD1、批大小 1。宿主维护任务按正常配置启动，checkpoint 周期 60 秒，metrics 周期 30 秒。每轮从新建 Chunk 开始，Create、数据构造、校验在 Append 计时区间外。
- KVM 虚机，32 个 vCPU，Xeon Platinum 8582C，Linux 5.15.120。私有 128 MiB 镜像位于 `/data00`，文件系统是 ext4，设备是 virtio-blk `/dev/vdb`，PCI ID 为 `1af4:1042`。每次启动检查打开镜像的写描述符带 `O_DIRECT`。普通 Append 完成时没有单笔 fsync。客户机没有可见 NVMe namespace，宿主机的介质类型和掉电持久化时间无法从本次测量确定。

## 当前服务端如何提交 IO

请求协程进入 ChunkFS，在磁盘 owner 上调用 `spdk_blob_io_write`。AIO bdev 构造 `pwritev`，通过 Linux `io_submit` 提交。请求协程等待信号量时，同一原生线程上的 Photon poller 协程调用 `spdk_thread_poll`。Linux AIO 的完成环有结果后，SPDK 逐层回调到 ChunkFS，随后才唤醒请求协程。默认策略在有未完成 IO 时轮询，空闲后才使用休眠间隔。设置 `--spdk-aio-interrupts` 后，owner 可以等待 SPDK 完成描述符。[服务端提交与轮询](../../../src/chunkserver/spdk_chunk.cc) · [SPDK AIO bdev](https://github.com/spdk/spdk/blob/v25.09/module/bdev/aio/bdev_aio.c) · [本项目的 AIO 补丁](../../../cmake/spdk-v25.09-aio.patch)

Photon 自带两套可选封装。bdev 封装在独立的原生线程上启动 SPDK app，通过消息提交请求。NVMe 封装在 Photon 协程中轮询 NVMe qpair。当前使用的 Photon 构建关闭了 `PHOTON_ENABLE_SPDK`，ChunkFS 直接驱动自己的 SPDK thread 和 blobstore。RTC 在用户态提交、回调和恢复三个位置都由同一磁盘 owner 承担。[Photon bdev 实现](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/spdkbdev-wrapper.cpp) · [Photon NVMe 实现](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/spdknvme-wrapper.cpp) · [SPDK 线程模型](https://spdk.io/doc/concurrency.html)

## 默认轮询下的时间分布

owner 固定 CPU 8，独立客户端固定 CPU 9–11。表中时间单位为 µs。前三行按同一请求的单调时间戳切段，均值可以相加。各列的分位数分别计算。

| 阶段 | 均值 | P50 | P95 | P99 |
|---|---:|---:|---:|---:|
| spdk blob 提交 → 客户机块请求下发 | 2.96 | 2.83 | 3.70 | 4.65 |
| 客户机块请求下发 → 完成 | 321.30 | 333.93 | 466.61 | 571.87 |
| 客户机块请求完成 → ChunkFS 收到 SPDK 回调 | 14.59 | 12.51 | 24.19 | 35.24 |
| **spdk blob 提交 → 回调** | **338.86** | **356.96** | **492.05** | **608.89** |
| 回调 → 请求协程恢复，单列 | 0.96 | 1 | 1 | 2 |

在提交阶段，进入 `io_submit` 之前的 P50 为 0.64 µs，从系统调用入口到块请求下发为 2.17 µs。完成后的 12.51 µs 同时覆盖 Linux 完成处理、AIO 完成环可见、owner 取完成和 SPDK 回调。该边界内各步骤的独立时间尚未测量。块设备阶段包括 virtio 队列、虚拟化后端及完成通知回到客户机，宿主机内部没有观测点。

取第二轮 `trace_id=7000569`，实际发生的是 **3.191 + 330.256 + 23.517 = 356.964 µs**。Linux 提交线程和 ChunkFS 回调线程都是 TID 955908，整个区间这个线程没有被切出。CPU 14 收到块完成通知，CPU 8 执行 SPDK 回调。单看整个窗口的最大值也会掩盖不同成因。默认轮询组有一笔块请求耗时 230 µs，块完成后约 4.90 ms 才执行回调，期间没有记录到 owner 被 Linux 切出；客户机数据不足以定位这笔异常的具体原因。[逐笔观测](../../../tests/benchmarks/results/2026-11-22-server-io/policy-io.csv.gz)

每个用户请求是 4,096 B，布局中每页有效载荷是 4,082 B。默认轮询的 9,216 笔各有一次 spdk blob 数据提交，其中 9,186 笔写 8 KiB，30 笔写 12 KiB。9,180 笔对应一个 Linux 块请求，36 笔对应两个。对两个子请求，表中取首次下发到最后完成的墙钟区间；仅统计一个块请求的样本时，块设备时间占比仍为 94.8%。[每轮物理请求和字节数](../../../tests/benchmarks/results/2026-11-22-server-io/policy-trials.json)

## 完成通知和绑核对照

| 9,216 笔/条件，P50 / P99，µs | 默认轮询 | 完成通知 |
|---|---:|---:|
| 仅服务端 trace，spdk blob 提交 → 回调 | 256.66 / 561.69 | 425.97 / 775.21 |
| 同时记录内核事件，spdk blob 提交 → 回调 | 356.96 / 608.89 | 433.36 / 781.88 |
| 同时记录内核事件，块完成 → 回调 | 12.51 / 35.24 | 32.93 / 328.32 |
| 块完成后，owner 未在 CPU 上的时间 | 0 / 0 | 29.91 / 311.06 |
| 提交到回调内发生 owner 切出的请求 | 7 / 9,216 笔 | 9,216 / 9,216 笔 |

完成通知让 owner 在 IO 等待期间可以睡眠，这段睡眠与设备工作重叠。只看块完成之后，通知模式仍有明显的唤醒尾延迟。默认轮询在六次采集中的块设备时间占比为 91.8%–95.9%。采集内核事件的运行与仅做服务端 trace 的运行有明显时间差，应使用后者估计常规后端延迟，使用同笔内核事件定位耗时。关闭所有逐笔 trace 的普通 SDK 调用，轮询组 P50/P99 为 479.26/953.99 µs。[轮询与完成通知结果](../../../tests/benchmarks/results/2026-11-22-server-io/policy-summary.json)

第二组实验使用同一条 virtio 队列，依次让 CPU 8、CPU 14 承担 owner。该队列的 IRQ 64 由 CPU 14 处理。两种位置的客户端 CPU 相同，采集器绑定 CPU 20，采集日志写到 tmpfs，AIO 镜像仍在同一 `/data00` 磁盘上。

| 默认轮询，P50 / P99，µs | owner CPU 8 | owner CPU 14 |
|---|---:|---:|
| 块完成 → 回调，采集内核事件 | 22.62 / 33.00 | 3.70 / 13.88 |
| spdk blob 提交 → 回调，仅服务端 trace | 385.52 / 611.69 | 234.62 / 426.96 |
| 普通 SDK 调用往返，关闭逐笔 trace 和内核采集 | 530.12 / 993.14 | 706.46 / 1,185.82 |

六轮中，将 owner 放在 CPU 14 都缩短了后端 P50 和 P99，同时普通请求的往返 P50 和 P99 都上升。在有 trace、未采集内核事件的样本中，逐笔算出的服务端 trace 区间外耗时中位数由 217.69 µs 增至 382.62 µs，具体成因还需独立分解。CPU 14 上的请求也会切给内核 worker，整个 IO 期间 owner 切出的时间 P50 仅 1.33 µs。保留低延迟场景的默认轮询和可配置的 owner 绑核。部署时应同时比较业务往返和存储回调两项指标，物理 NVMe 需要在直通设备上单独测量。[绑核数据](../../../tests/benchmarks/results/2026-11-22-server-io/affinity-summary.json) · [逐笔绑核结果](../../../tests/benchmarks/results/2026-11-22-server-io/affinity-io.csv.gz)

## 复现与核对

归档包含 SDK 驱动源文件、运行脚本、同一时钟上的服务端 trace、按测试镜像物理扇区筛选的块事件以及 owner 的调度事件。每个采集条件都按序号、起止时间、原生 TID、下发与完成的扇区和实际字节数对齐。分析器检查每一笔分段之和，包含所有正式采集样本。应用端点与 perf 使用同机 `CLOCK_MONOTONIC`。Linux 内核的调度记录仅覆盖客户机调度。[运行脚本与分析器](../../../tests/benchmarks/results/2026-11-22-server-io/reproduce.tar.gz) · [原始观测](../../../tests/benchmarks/results/2026-11-22-server-io/observations.tar.xz)

从仓库根目录运行，`BUILD` 指向包含生产 ChunkServer 和 Client 的 Release 目录，`OUT` 指向已创建的空目录。机器需提供相应 CPU、perf tracepoint 访问权限和支持 FIEMAP 的本地文件系统。

```sh
RESULTS=tests/benchmarks/results/2026-11-22-server-io
tar -xf "$RESULTS/reproduce.tar.gz" -C "$OUT"
clang++-16 -stdlib=libc++ -std=c++17 -O2 -Iinclude "$OUT/standalone-client.cc" \
  -L"$BUILD" -Wl,-rpath,"$BUILD" -lkytestore_client -o "$OUT/driver"
python3 "$OUT/collect.py" "$BUILD" "$OUT/driver" "$OUT/policy" --period 1
python3 "$OUT/analyze.py" "$OUT/policy" "$OUT/policy-analysis"
# Choose a fresh directory on tmpfs for the affinity experiment.
python3 "$OUT/collect.py" "$BUILD" "$OUT/driver" "$TMPFS_OUT/affinity" --period 1 --affinity
python3 "$OUT/analyze.py" "$TMPFS_OUT/affinity" "$OUT/affinity-analysis"
```
