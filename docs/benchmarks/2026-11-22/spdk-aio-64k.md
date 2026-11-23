# 64 KiB Append 和 Read 的持续吞吐

2026-11-22，北京时间。生产存储链路为 SDK → 本机 TCP → ChunkServer → spdk blob → SPDK AIO。设备在途上限取默认值 32 时，4 个并发调用达到 171.1 MiB/s 写、167.7 MiB/s 读，分别达到本轮并发扫描峰值的 98.0% 和 99.1%。吞吐均按 SDK 成功传输的用户字节计算。 [逐轮结果](../../../tests/benchmarks/results/2026-11-22-aio-64k/trials.csv)

## 并发与尾延迟

23:09:18 至 23:14:49，在每个条件下预热一轮，再测五轮。表内每项为五轮中位数，P99 先在每轮内按单次 SDK 调用计算。每个线程使用独立 Chunk、至多一个在途调用，共享一个 SDK，连接数与线程数相等。每轮先 Append 再顺序读回，同一 Chunk 内按 offset 递增，Chunk 间并发。 [并发扫描驱动](../../../tests/benchmarks/results/2026-11-22-aio-64k/sweep.py)

| SDK 并发 | 设备在途上限 | Append MiB/s | Read MiB/s | Append P99 ms | Read P99 ms |
|---:|---:|---:|---:|---:|---:|
| 1 | 32 | 98.5 | 107.7 | 1.30 | 1.12 |
| 2 | 32 | 136.1 | 155.3 | 1.64 | 1.54 |
| 4 | 32 | 171.1 | 167.7 | 2.74 | 2.72 |
| 8 | 32 | 171.6 | 168.7 | 6.05 | 5.88 |
| 16 | 32 | 171.5 | 168.6 | 11.17 | 11.20 |
| 32 | 32 | 172.5 | 168.8 | 19.76 | 19.69 |
| 64 | 32 | 174.6 | 169.1 | 37.11 | 35.67 |
| 64 | 64 | 174.8 | 168.9 | 38.98 | 38.10 |

固定 64 个 SDK 调用时，设备在途上限由 32 调到 64，观测到的峰值也从 32 到 64，写吞吐只增加 0.1 MiB/s，读吞吐略降。此前 32 并发的 64 MiB 短测录得写 204.7 MiB/s，本次相同并发每阶段增到 512 MiB，写为 172.5 MiB/s。容量规划更适合采用长负载的稳定值。 [此前的短负载](io-uring-submit-timing.md) · [本次逐轮数据](../../../tests/benchmarks/results/2026-11-22-aio-64k/trials.csv)

## 写入字节与校验

在 32 并发下，每轮 8,192 笔 Append 共写 512 MiB 用户数据，向 spdk blob 提交 545.75 MiB 数据，字节放大 1.066 倍，每笔一次数据提交。写 172.5 MiB/s 对应约 183.9 MiB/s 的 spdk blob 写入，读 168.8 MiB/s 对应约 179.9 MiB/s 的读取。此前相同挂载点上，Photon 直写 68 KiB、Linux AIO、QD32 量得 181.4 MiB/s，直读为 179.8 MiB/s。两组测试的并发分别在 SDK 和文件接口计数。 [逐轮字节数](../../../tests/benchmarks/results/2026-11-22-aio-64k/trials.csv) · [同尺寸附近的直接 IO 基线](io-uring-queue-depth.md#photon-直接文件-io)

并发扫描使用同进程的 SDK 和服务端，通过真实 TCP、RPC 校验、页校验和 spdk blob 传输数据，生命周期 journal 使用内存测试实现。每个条件都使用新建且预分配的镜像和 Chunk，Create、格式化和关闭在计时之外。正式轮每阶段每个条件传输 128 MiB（1 并发）、256 MiB（2 并发）或 512 MiB（4 至 64 并发），每轮打乱条件顺序。正式轮共完成 276,480 次 Append 和同样数量的 Read。逐次读回比对通过，两种操作均为每笔一次 RPC、一次数据提交，记录到的 Busy 重试、IO 错误及 staging copy 字节数均为零。 [基准实现](../../../tests/benchmarks/chunkserver_bench.cc) · [完整命令与日志](../../../tests/benchmarks/results/2026-11-22-aio-64k/observations.tar.xz)

## 独立进程复测

使用正式的 ChunkServer 可执行文件、真实 journal 和 60 秒周期的 chunk meta checkpoint。SDK 与 CS 分属两个进程，默认 1 GiB 进程预算导出 18 个连接名额，设备上限仍为 32。每个 Chunk 预分配 128 MiB，每个调用线程连续 Append 2,048 笔，再逐字节读回。8/16 并发先测三轮，独立重复三轮，4/18 并发另测三轮。下表 8/16 取第一组三轮中位数，4/18 取边界组三轮中位数。18 并发每轮每阶段传输 2.25 GiB。[首组](../../../tests/benchmarks/results/2026-11-22-aio-64k/production-trials.csv) · [重复组](../../../tests/benchmarks/results/2026-11-22-aio-64k/repeat-trials.csv) · [边界组](../../../tests/benchmarks/results/2026-11-22-aio-64k/boundary-trials.csv)

| SDK 并发 | Append MiB/s | Read MiB/s | Append P99 ms | Read P99 ms |
|---:|---:|---:|---:|---:|
| 4 | 167.6 | 166.5 | 2.77 | 2.78 |
| 8 | 168.3 | 166.4 | 6.18 | 5.83 |
| 16 | 168.3 | 166.7 | 11.62 | 11.46 |
| 18 | 168.2 | 166.8 | 13.11 | 12.82 |

三组共写入并读回 26.25 GiB 正式样本。驱动验证每个 Append 的本地实例、分配起点和返回 EOF，校验每个 Read 的长度与内容。服务端的业务错误、传输错误、RPC CRC 失败和连接拒绝计数均为零。首次格式化测试镜像耗时在读写计时之外，日志有等待格式化元数据回调的提示。 [独立 SDK 驱动](../../../tests/benchmarks/results/2026-11-22-aio-64k/sdk_load.cc) · [服务端日志](../../../tests/benchmarks/results/2026-11-22-aio-64k/observations.tar.xz)

## 环境与复现

本地 main 基线 bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63 加工作区修改，Clang 16.0.6、libc++、Release、jemalloc、SPDK v25.09。KVM 32 vCPU，Linux 5.15.120，/data00 为 virtio-blk /dev/vdb 上的 ext4。每次检查实际数据 FD 的 O_DIRECT。盘 owner 在 CPU 8，SDK 在 CPU 9–15，独立服务的辅助线程在 CPU 16–17。读写分阶段测量，未测混合负载、断电持久化或直通 NVMe。全部采样在北京时间 23:09 至 23:25。[运行清单及二进制指纹](../../../tests/benchmarks/results/2026-11-22-aio-64k/run.json)

在仓库根目录使用启用 SPDK 的 Release 构建。下例 BUILD 为构建目录，OUT 为已有的私有输出目录，SCRATCH 为数据盘暂存目录。自定义 libc++ 安装位置可按清单中的 CMake 编译及链接参数补充。

```sh
REC=tests/benchmarks/results/2026-11-22-aio-64k
python3 "$REC/sweep.py" "$BUILD/chunkserver_bench" "$OUT/sweep" --scratch "$SCRATCH"
clang++-16 -std=c++20 -stdlib=libc++ -O2 -pthread -Iinclude "$REC/sdk_load.cc" \
    -L"$BUILD" -Wl,-rpath,"$BUILD" -lkytestore_client -o "$OUT/sdk-load"
python3 "$REC/standalone.py" "$BUILD/kytestore_chunkserver" "$OUT/sdk-load" "$OUT/regular" --scratch "$SCRATCH"
python3 "$REC/standalone.py" "$BUILD/kytestore_chunkserver" "$OUT/sdk-load" "$OUT/boundary" --boundary --scratch "$SCRATCH"
```
