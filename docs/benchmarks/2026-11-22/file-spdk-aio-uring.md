# ChunkServer 的 file、SPDK AIO 与 io_uring

在这台 ext4/virtio 虚机上，建议将 Chunk 数据面收敛到同一套 spdk blob 实现。两边均预分配时，单路 64 KiB Append 吞吐从 9.84 增至 75.42 MiB/s，独立 SDK 测到的 P99 从 8.94 降至 1.32 ms。两个生产配置均通过 Linux AIO 提交。单独启用 Photon io_uring 后，8 KiB 单路直写的 P99 为 716 µs，与 libaio 相同。[逐轮吞吐](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/matched-trials.csv) · [独立进程延迟和 Photon 结果](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/summary.json)

## 数据面与实际提交方式

| 位置 | file | spdk-aio |
|---|---|---|
| 应用交给 CS 的存储目标 | 目录，每个 Chunk 实例对应一个普通文件，文件描述符缓存有上限 | 一个预先准备的镜像文件，每个 Chunk 实例对应其中一个 spdk blob |
| SDK 和 CS 的 RPC | loopback TCP，Photon epoll | 相同 |
| 常规前台数据 IO | 每个 4 KiB 物理页复制到对齐缓冲区或从中复制，通过 Photon libaio 逐页提交并等待 | 批量提交连续页，默认上限 64 页。请求缓冲区属于 DMA 池时直接传给 spdk blob |
| 内核提交与完成 | Linux AIO 的 `io_submit`，通过 Photon 等待完成 | SPDK AIO bdev 的 `io_submit`，磁盘 owner 轮询完成环并在同一线程执行回调 |

生产构建的 `PHOTON_ENABLE_URING=OFF`。CS 启动时始终选择 Photon epoll，`file` 同时初始化 Photon libaio，SPDK 模式自行初始化 bdev。对每个真实 CS 单独跟踪了从启动、创建、64 次 Append、64 次 Read 到退出的整个过程。`file` 有 269 次 `io_submit`，`spdk-aio` 有 675 次，两者的 `io_uring_setup` 和 `io_uring_enter` 均为零。计数包含 SPDK 格式化及生命周期 IO，逐请求的数据 IO 见下表。选项 `--spdk-aio-interrupts` 只改变等待完成的方式。[系统调用记录](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/io-engines.txt) · [CS 初始化](../../../src/service/chunkserver_host.cc) · [现行文件后端](../../../src/chunkserver/file_chunk_fs.cc) · [spdk blob 提交与完成](../../../src/chunkserver/spdk_chunk.cc)

## SDK 到 ChunkServer 的测量

2026-11-22 北京时间，20:34–20:36 运行仓库统一基准的两种默认分配策略，20:37–20:38 检查独立生产进程，20:50–20:52 用同一容量和预分配策略复测吞吐。版本为本地 `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` 加当时的工作区改动，Release、Clang 16.0.6、libc++ 16、jemalloc、SPDK v25.09、Photon `2c70e439`。覆盖率和故障注入均关闭。KVM 虚机有 32 个 Xeon Platinum 8582C vCPU，Linux 5.15.120.bsk.3-amd64，`/data00` 为 ext4，客户机设备为 virtio-blk `/dev/vdb`。本次未接入 PCIe NVMe。[二进制指纹和各组时间](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/run.json)

吞吐以用户数据 MiB/s 计，取六轮的中位数。每组先额外预热一轮，正式轮交替运行后端，每个样本使用新的目标。两侧使用相同的 `Create(capacity, preallocate=true)`，容量等于每个 Chunk 接下来要写的字节数。Create 在计时区间外。QD1 为一个 Chunk、一个生产者、一个连接。QD8 为八个 Chunk、八个生产者和八个连接，每个生产者一次只发一笔，批大小均为 1。磁盘 owner 绑定 CPU 8，客户端可用 CPU 9–13。统一基准内嵌 CS，以 TCP 调用服务，写完再读，每笔核对数据，生命周期使用易失性基准配置。两种分配策略下的正式轮均无 Busy 重试和数据 IO 错误。[相同预分配逐轮结果](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/matched-trials.csv) · [各自默认分配逐轮结果](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/unified-trials.csv)

| 用户请求 | file Append | spdk-aio Append | file Read | spdk-aio Read | 每笔 Append 数据提交，file / spdk blob |
|---|---:|---:|---:|---:|---:|
| 4 KiB，QD1 | 3.95 | 7.28 | 5.36 | 10.79 | 2.00 / 1 |
| 64 KiB，QD1 | 9.84 | 75.42 | 19.59 | 72.32 | 17.05 / 1 |
| 64 KiB，QD8 | 13.15 | 185.50 | 126.80 | 169.49 | 17.05 / 1 |
| 1 MiB，QD1 | 12.52 | 270.62 | 24.23 | 272.28 | 257.88 / 5 |

file 的数据提交数按实际数据 IO 字节数除以 4,096 计算，每页调用一次 libaio。SPDK 列取 spdk blob 数据提交计数，单次 blob 请求在内核块层仍可能拆分。64 KiB 单路 Append 中，两者平均都向数据面写 69,845 B，file 另复制同样多的 staging 数据，SPDK 这项计数为零。页编码和尾页处理仍有自己的拷贝。4 KiB 单路 Append 的进程 CPU 时间约为 file 142 µs/笔、SPDK 432 µs/笔，含内嵌服务端和客户端。默认主动轮询消耗 CPU，独立生产 CS 在小 IO 写完时的 RSS 中位数分别为 32.35 和 111.39 MiB。[阶段计数和 CPU 数据](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/summary.json)

独立进程使用公共 `ChunkSdk` 和生产 `kytestore_chunkserver`。两侧均显式预分配，检查实际数据写 FD 的 `O_DIRECT`。每种组合运行六次，4 KiB 每轮 1,024 笔，64 KiB 每轮 192 笔。下表为合并所有单笔 SDK 调用后的 P50 / P99，单位为 ms。检查了 14,592 笔 Append 的返回起点与 EOF，以及停机前和 24 次正常重启后的各 14,592 笔逐字节回读。普通 Append 成功并不额外执行每笔 fsync。本轮重启验证的边界是进程正常关闭后恢复。[独立进程原始延迟和验证日志](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/observations.tar.xz)

| 用户请求，QD1 | file Append | spdk-aio Append | file Read | spdk-aio Read |
|---|---:|---:|---:|---:|
| 4 KiB | 1.002 / 1.967 | 0.525 / 1.094 | 0.862 / 1.863 | 0.356 / 0.879 |
| 64 KiB | 6.106 / 8.939 | 0.669 / 1.317 | 3.056 / 7.056 | 0.626 / 1.411 |

## Photon io_uring 实验

20:42–20:43，在独立构建中为相同 Photon 提交启用 io_uring，链接 liburing 2.15。同一可执行文件分别走 `INIT_EVENT_EPOLL + libaio_pwritev/preadv` 和 `INIT_EVENT_IOURING + iouring_pwritev/preadv`。同一个 64 MiB 文件先以 direct IO 写实，同一组偏移使用一个对齐的 iovec，磁盘协程固定 CPU 8，关闭 SQPOLL 和 IOPOLL。8 和 68 KiB 接近业务 4 和 64 KiB 请求编码后常见的物理字节数。每轮写后执行真实 fsync，再逐字节校验读取；该屏障在计时区间外。每笔验证协程在同一原生线程上恢复。系统调用跟踪在另一轮独立进行，io_uring 组观测到 138 次 `io_uring_enter`。这组数据覆盖 Photon 和文件描述符，SDK、RPC 和 spdk blob 均在计时范围外。[Photon 的 io_uring API](https://github.com/alibaba/PhotonLibOS/blob/2c70e439dd1ca01065ff4412ad465e5a4e1aaa12/io/iouring-wrapper.h) · [逐轮结果](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/photon-trials.csv)

| 物理 IO | libaio 写 / 读，MiB/s | io_uring 写 / 读，MiB/s | 六轮中 io_uring 吞吐更高的轮数，写 / 读 |
|---|---:|---:|---:|
| 8 KiB，QD1 | 18.18 / 24.05 | 17.67 / 24.55 | 2 / 3 |
| 8 KiB，QD8 | 114.70 / 117.00 | 102.31 / 136.42 | 1 / 5 |
| 68 KiB，QD1 | 126.60 / 146.95 | 124.02 / 159.62 | 3 / 3 |
| 68 KiB，QD8 | 451.26 / 268.30 | 391.46 / 297.77 | 3 / 3 |

8 KiB 单路写 P50 / P99 从 420 / 716 µs 变为 431 / 716 µs。8 KiB 八路的读吞吐改善，写吞吐下降，较大 IO 的逐轮结果波动明显。虚机上的结果支持按请求类型评估收益。此前对单路 4 KiB Append 的跟踪显示，spdk blob 提交至回调的大部分时间位于客户机块请求下发至完成区间。[单路延迟](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/summary.json) · [块请求延迟归因](server-io.md)

## 收敛方案与接入条件

1. 建议保留一套持久化 Chunk 数据实现 `PhotonSpdkChunkFS`。普通 Linux 开发机和虚机连接文件镜像，裸盘 NVMe 部署连接 PCI 地址和 namespace；两者复用 spdk blob、DMA、生命周期和恢复。迁出 file 数据面前，先独立保留启动所需的目录所有权、磁盘身份、journal 和 chunk meta checkpoint，再迁移依赖普通 Chunk 文件的测试。SDK 的独立构建可以保留。已有 `.chunk` 目录与 spdk blobstore 镜像使用各自的容器布局。[启动代码](../../../src/service/chunkserver_host.cc) · [SPDK NVMe 驱动](https://spdk.io/doc/nvme.html)
2. 要在镜像上使用 io_uring，合适的接入点是 SPDK 的块设备驱动，由现有磁盘 owner 提交和处理完成。打开 Photon 的 io_uring 编译开关只能让 Photon 的显式 io_uring API 可用。PCIe 直通 NVMe 已通过用户态硬件队列异步提交。RPC 的 Photon 网络引擎可以独立评估。[SPDK AIO 实现](https://github.com/spdk/spdk/blob/v25.09/module/bdev/aio/bdev_aio.c) · [Photon 引擎初始化](../../../src/service/chunkserver_host.cc)
3. 20:48 以生产 CS 的同一组对象文件单独重链接，仅用 SPDK v25.09 原版 uring bdev 替代 AIO 设备挂接。该模块报告支持 Read、Write，FLUSH 返回 `ENOTSUP`，CS 在服务端口监听前按预期以退出码 2 终止。上游 uring 模块还允许 `O_DIRECT` 打开失败时降级为普通打开。接入前应强制 direct IO，完成可传播成功或错误的真实 fsync 屏障，再验收队列满、短提交、Seal、修复安装、异常重启。满足这些条件后，在同一套 spdk blob 上按 SDK 的 P99、吞吐与每笔 CPU 决定是否替换 AIO。[启动探针结果](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/io-engines.txt) · [SPDK uring 打开逻辑](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c#L84-L100) · [SPDK uring 操作支持](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c#L648-L663)

## 复现

归档提供 SDK 驱动、两种引擎的 Photon 驱动、独立 CS 跟踪、SPDK 挂接探针和汇总脚本。原始包保留预热和正式轮的命令、时间及日志。按原始包目录结构运行 `python3 summarize.py RAW_DIR OUTPUT_DIR` 可从逐笔数据重新生成表格。下列命令在仓库根目录使用 Release Ninja 构建，`BUILD` 指向生产构建目录，`OUT` 指向已创建的私有目录。独立安装的 libc++ 或 libaio 需设置相应的头文件与链接库搜索路径。[驱动和复现脚本](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/reproduce.tar.gz) · [原始记录](../../../tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/observations.tar.xz) · [编译条件](../../publish/build.md)

```sh
tar -xf tests/benchmarks/results/2026-11-22-file-spdk-aio-uring/reproduce.tar.gz -C "$OUT"
clang++-16 -stdlib=libc++ -std=c++17 -O2 -Iinclude "$OUT/sdk-driver.cc" \
  -L"$BUILD" -Wl,-rpath,"$BUILD" -lkytestore_client -o "$OUT/sdk-driver"
python3 "$OUT/standalone.py" "$BUILD" "$OUT/sdk-driver" "$OUT/standalone"
python3 "$OUT/live-syscalls.py" "$BUILD" "$OUT/sdk-driver" "$OUT/live-probe"
python3 "$OUT/compare.py" "$BUILD" "$OUT/bench"
python3 "$OUT/matched-profile.py" "$BUILD" "$OUT/matched-build"
python3 "$OUT/compare.py" "$OUT/matched-build" "$OUT/matched"
PHOTON_SRC="$PHOTON_SRC" EXPERIMENT="$OUT" bash "$OUT/run-photon.sh"
python3 "$OUT/uring-gate.py" "$BUILD" "$SPDK_ROOT" "$OUT/uring-prefix" "$OUT/uring-gate"
python3 "$OUT/summarize.py" "$OUT" "$OUT/summary"
```
