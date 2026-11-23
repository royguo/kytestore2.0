# io_uring 高并发对照

2026-11-22，北京时间 21:16–21:42。生产 ChunkServer 继续使用 SPDK AIO。以 SDK 峰值吞吐为判据，4 KiB 的 Append 和 Read 均由 AIO 领先。io_uring 对较长负载下的小写尾延迟、Photon 直接文件 IO 有实测收益。64 KiB 高并发读的吞吐在两种引擎上几乎相同。

## SDK 到 spdk blob

每个 SDK 调用同步等待完成，每个调用线程对应一个 Chunk。SDK 使用 TCP，持久数据进入独立 AIO 镜像。两组使用相同的 Photon epoll、RPC、校验、DMA、spdk blob 和 owner 完成回调。AIO 组使用生产 Linux AIO bdev，io_uring 组只在基准程序挂接设备时换成实验 bdev。每次启动检查实际数据 FD 的 `O_DIRECT`。每个格子为六轮吞吐中位数，单位 MiB/s，顺序 **AIO / io_uring**。默认设备在途 IO 上限为 32。[逐轮 SDK 数据](../../../tests/benchmarks/results/2026-11-22-io-depth/sdk-trials.csv)

| SDK 并发 | 4 KiB Append | 4 KiB Read | 64 KiB Append | 64 KiB Read |
|---:|---:|---:|---:|---:|
| 1 | 6.9 / 6.5 | 9.3 / 9.9 | 74.3 / 82.9 | 77.0 / 115.2 |
| 8 | 37.8 / 35.7 | 47.8 / 46.0 | 182.1 / 182.7 | 169.3 / 169.4 |
| 16 | 71.4 / 63.0 | 80.6 / 81.2 | 187.1 / 191.0 | 169.6 / 169.3 |
| 32 | **106.4 / 82.3** | **102.4 / 88.0** | **200.0 / 205.0** | 169.9 / 169.6 |
| 64 | 92.4 / 75.5 | 89.1 / 83.0 | 197.6 / 203.0 | **170.0 / 170.2** |

在 32 并发，4 KiB Append 的 P99 为 2.11 / 2.49 ms，全进程 CPU 为 59.7 / 72.7 µs 每次。此处 AIO 的写吞吐六轮均领先，读吞吐六轮中五轮领先。64 个 SDK 调用在途时，4 KiB Append 实测设备在途峰值的中位数为 30 / 32，64 KiB 为 32 / 32。[各并发点的 P50、P99、CPU 和队列峰值](../../../tests/benchmarks/results/2026-11-22-io-depth/summary.csv)

## 增加负载长度和设备队列深度

固定 64 个 SDK 调用线程，将每轮 4 KiB 的每阶段请求数从 4,096 提高到 16,384，将 64 KiB 从 2,048 提高到 4,096。分别配置设备在途上限 32 和 64。格式仍为 **AIO / io_uring**。表中 P99 是每轮 SDK 请求 P99 的中位数，CPU 包含同进程 SDK、RPC 及存储线程。[逐轮长负载数据](../../../tests/benchmarks/results/2026-11-22-io-depth/sdk-steady-trials.csv)

| 设备上限 | 请求 | 吞吐 MiB/s | P99 ms | CPU µs/次 |
|---:|---|---:|---:|---:|
| 32 | 4 KiB Append | 95.8 / 87.5 | 9.00 / 4.13 | 66.8 / 70.4 |
| 64 | 4 KiB Append | 95.1 / 87.0 | 7.62 / 4.06 | 66.0 / 71.0 |
| 32 | 4 KiB Read | 39.1 / 40.6 | 12.67 / 12.33 | 134.5 / 130.6 |
| 64 | 4 KiB Read | 39.2 / 40.7 | 7.85 / 7.84 | 134.2 / 130.8 |
| 32 | 64 KiB Append | 182.1 / 185.7 | 35.48 / 36.80 | 398.8 / 389.5 |
| 64 | 64 KiB Append | 182.1 / 184.9 | 41.13 / 40.69 | 397.3 / 391.4 |
| 32 | 64 KiB Read | 169.7 / 169.2 | 35.45 / 36.56 | 451.0 / 453.7 |
| 64 | 64 KiB Read | 169.5 / 169.5 | 40.23 / 39.78 | 441.8 / 448.0 |

开放到 64 后，两种引擎的吞吐都基本持平。4 KiB Append 的实际设备在途峰值中位数为 64 / 32，其余三个场景均达到 64 / 64。io_uring 的 4 KiB 写 P99 在这组长负载下降约 47%，同时吞吐低约 8.5%。在同组负载中，它的 4 KiB Read 吞吐高约 4%。两组 SDK 实验的请求总数及每 Chunk 数据范围不同，表内同一行才是配对比较。当前数据不足以将两个负载间的绝对差距归因给设备或调度器。

## Photon 直接文件 IO

单独测同一个 Photon 程序在 ext4 文件上的提交能力。CPU 8 上的协程分别调用 Photon libaio 和 io_uring 的 vectored read/write，所有完成均核验线程 ID，使用同一个预先写满的 544 MiB 文件，逐次校验读回数据。8 KiB 和 68 KiB 对应 4 KiB 和 64 KiB 用户请求的常见整页物理传输大小。结果使用**物理** MiB/s，SDK 表使用**用户** MiB/s。[直接 IO 逐轮数据](../../../tests/benchmarks/results/2026-11-22-io-depth/direct-trials.csv)

| 设备并发 | 8 KiB 写 | 8 KiB 读 | 68 KiB 写 | 68 KiB 读 |
|---:|---:|---:|---:|---:|
| 1 | 18.6 / 19.2 | 25.5 / 24.8 | 121.3 / 122.0 | 144.4 / 141.9 |
| 8 | 112.0 / 106.6 | 111.5 / 124.5 | 182.2 / 183.7 | 179.8 / 179.8 |
| 16 | 189.1 / 195.9 | 79.1 / 220.9 | 181.9 / 183.1 | 180.0 / 179.8 |
| 32 | 188.8 / 322.8 | 79.7 / 188.0 | 181.4 / 184.1 | 179.8 / 179.8 |
| 64 | 191.6 / 358.9 | 79.0 / 181.0 | 181.8 / 183.5 | 179.9 / 179.8 |
| 128 | 191.9 / 359.7 | 79.5 / 181.3 | 181.8 / 183.7 | 179.9 / 179.9 |
| 256 | 194.3 / 276.7 | 79.3 / 180.9 | 183.3 / 187.0 | 179.8 / 180.0 |

QD128 的 8 KiB 写在 io_uring 上快 87%，读达到 2.28 倍。SDK 的两组对照都保留 Photon epoll，并由 SPDK 提交数据 IO。仅改变 Photon 的事件引擎不会改变已有 SPDK AIO bdev 的磁盘提交路径。PCIe NVMe 路径直接向控制器提交请求，真盘需要独立测量。[生产 Photon 入口](../../../src/service/chunkserver_host.cc) · [SPDK 块设备说明](https://spdk.io/doc/bdev.html)

## 环境、边界与复现

- 基线为本地 `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` 加工作区改动。Release，Clang 16.0.6、libc++ 16、jemalloc、Photon `2c70e439dd1c`、SPDK v25.09、实验用 liburing 2.15。宿主可见设备是 KVM 客体的 virtio-blk，Linux 5.15.120，32 vCPU，磁盘挂载为 `/data00` 的 ext4。SDK 在 CPU 9–15，盘 owner 在 CPU 8。测试期间的本地编译使用其他 CPU。[北京时间、版本及二进制 SHA-256](../../../tests/benchmarks/results/2026-11-22-io-depth/run.json)
- 每个条件先预热一轮，再跑六轮。在每轮内打乱用例顺序，并交替先测哪种引擎。SDK 基准使用真实 TCP、spdk blob 和镜像，生命周期 journal 使用内存 fixture。Create、格式化、fsync 和退出耗时在两组 SDK 读写计时之外。六轮正式样本共有 1,514,496 笔 SDK 操作，所有成功的 Read 均比对数据，校验每次调用对应一次 RPC，Busy 重试、阶段 IO 错误和 staging copy 字节数均为零。Photon 直接 IO 共 3,588,096 笔。第六轮的 68 KiB、QD1 与一次 128 笔的小型挂接验证短暂重叠，仅此低并发样本受影响。此前的单路对照另有独立 SDK/CS 进程及内核提交跟踪。[本次试验日志及分段计数](../../../tests/benchmarks/results/2026-11-22-io-depth/observations.tar.xz) · [前次独立进程测量](file-spdk-aio-uring.md)
- SPDK v25.09 原版 uring bdev 缺少生产生命周期所需的 FLUSH。实验程序单独链接该模块，强制 direct open，加入带 drain 的 `IORING_OP_FSYNC`，并按实际提交数更新队列。实验版只用于性能对照，其设备错误及恢复语义仍须独立验收。[上游模块](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c) · [实验驱动、补丁和汇总脚本](../../../tests/benchmarks/results/2026-11-22-io-depth/reproduce.tar.gz)
- 生产 AIO 构建通过 50 项回归，故障注入构建通过 53 项，单独的无 SPDK 构建通过 36 项。24 次随机停机和损坏检查、20 个副本修复观测均通过。PCIe 路径已验证配置、缺盘预检查和驱动链接，实盘 IO 留待目标主机验收。[验收记录](../../../tests/benchmarks/results/2026-11-22-io-depth/validation.json)
- 复算统计时，将复现包里的 `summarize-depth.py` 指向本次原始数据目录即可。Photon 每笔计时按轮次、大小、并发、引擎、操作分开归档，每个文件是按请求序号排列的小端 32 位纳秒值。[逐次直接 IO 延迟](../../../tests/benchmarks/results/2026-11-22-io-depth/direct-latencies.tar.xz)

复测需要启用 SPDK 的 Release 构建、开启 io_uring 的独立 Photon 构建，以及 liburing 2.15 安装目录。两款 SDK 基准使用同一个 Client 共享库。下列命令在解开的复现包目录中运行，`SCRATCH` 指向目标数据盘已有的临时目录。后续代码只修改了 AIO 镜像挂接时的路径解析，验收构建通过已锁定的文件描述符打开同一 inode。

```sh
mkdir -p "$OUT"
clang++-16 -std=c++17 -O2 -stdlib=libc++ -I"$PHOTON_RING/include" photon-depth.cc \
  "$PHOTON_RING/output/libphoton.a" -L"$URING_PREFIX/lib" -Wl,-rpath,"$URING_PREFIX/lib" -luring \
  -L"$LIBAIO_PREFIX/lib" -Wl,-rpath,"$LIBAIO_PREFIX/lib" -laio -lssl -lcrypto -lz -ldl -pthread -o photon-depth
python3 sweep.py ./photon-depth "$OUT/direct" --data-dir "$SCRATCH"
python3 link-bench.py "$BUILD" "$SPDK_ROOT" "$URING_PREFIX" "$OUT/uring"
python3 rpc-depth.py "$BUILD/chunkserver_bench" "$OUT/uring/chunkserver_bench" "$OUT/sdk" --data-dir "$SCRATCH"
python3 rpc-depth.py --saturation "$BUILD/chunkserver_bench" "$OUT/uring/chunkserver_bench" "$OUT/steady" --data-dir "$SCRATCH"
```
