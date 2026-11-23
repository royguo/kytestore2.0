# io_uring 提交时机对 ChunkServer 的影响

2026-11-22 22:55–22:56（北京时间），对同一条 SDK → TCP → ChunkFS → spdk blob 链路测试三种镜像写法。SPDK AIO 在处理请求时调用 Linux `io_submit`。SPDK v25.09 的 uring bdev 先填好提交队列条目（SQE），由下一次 bdev poll 调用 `io_uring_submit`。实验版在填好每笔读写的 SQE 后立即尝试提交，沿用原来的完成轮询、CPU 绑定和存储语义。[SPDK AIO 源码](https://github.com/spdk/spdk/blob/v25.09/module/bdev/aio/bdev_aio.c) · [SPDK uring 源码](https://github.com/spdk/spdk/blob/v25.09/module/bdev/uring/bdev_uring.c)

## 同一条 SDK 链路的对照

32 个 SDK 线程、32 个连接，分别访问 32 个 Chunk，设备在途上限为 32。表中数字是六个正式轮次的中位数。每轮调整运行顺序，三种引擎的六种排列各用一次。吞吐按用户字节计算，CPU 包含 SDK 和服务器，后端耗时从 ChunkFS 提交计到收到 SPDK 回调，按每轮的采样请求取平均。[逐轮结果](../../../tests/benchmarks/results/2026-11-22-uring-submit/trials.csv)

| 引擎与提交时机 | 4 KiB Append MiB/s | 4 KiB Read MiB/s | 64 KiB Append MiB/s | 64 KiB Read MiB/s | 4 KiB Append 后端耗时 µs | 4 KiB Append 全进程 CPU µs/笔 |
|---|---:|---:|---:|---:|---:|---:|
| SPDK AIO，到请求即提交 | 98.2 | 97.7 | 204.7 | 169.9 | 404.2 | 63.2 |
| SPDK io_uring，等下一次轮询提交 | 83.3 | 87.8 | 207.0 | 170.1 | 527.2 | 72.3 |
| SPDK io_uring，到请求即尝试提交 | 97.3 | 98.5 | 214.1 | 170.1 | 415.2 | 64.4 |

两种 uring 实现的 4 KiB 读和写均在六轮中每轮由立即提交领先。4 KiB Append 的 SDK P99 从 2.49 ms 降到 2.12 ms，AIO 为 2.11 ms。这说明提交时机能解释当前镜像、该并发点的大部分吞吐差距。实际生产版本仍使用 SPDK AIO。更深队列、长负载和真实 PCIe NVMe 的性能需要在各自路径测量。[此前的并发曲线](io-uring-queue-depth.md)

## 提交前等待

另用单独的诊断二进制，在原 uring bdev 填好 SQE 以及即将调用 `io_uring_submit` 时读取 SPDK 时钟。统计实际传输 8 KiB 的请求，测量程序校验本轮提交数。表中每项是六轮平均值的中位数。吞吐对照的两个 uring 二进制均未加入该测点。[提交前计时](../../../tests/benchmarks/results/2026-11-22-uring-submit/before-submit.csv)

| 8 KiB 物理 IO | 每轮命中笔数 | 每批平均笔数 | SQE 就绪至尝试提交 µs | 提交调用本身 µs |
|---|---:|---:|---:|---:|
| 写 | 4,096 | 15.5 | 53.9 | 24.5 |
| 读 | 4,064 | 15.3 | 19.4 | 24.0 |

4,096 笔 4 KiB Append 产生 16 MiB 用户数据，三种配置均向 spdk blob 写入 32 MiB，均为每笔一次数据提交。最后一次读取每个 Chunk 时可复用尾页，剩余 32 笔读各发出 4 KiB 的物理 IO。表中的提交调用耗时按发出该请求的整批调用计时。提前提交也会改变设备接收请求的节奏，53.9 µs 不能用来逐项分摊两种策略的全部后端耗时差。

## 条件与复现

- 本地 `main@bd095cfe131ac789c77fa4b0c09ffe2c9c82ba63` 加工作区改动。Clang 16.0.6、libc++ 16、Release、Photon `2c70e439dd1c`、SPDK v25.09、liburing 2.15。KVM 客体的 `/data00` 为 virtio-blk 的 ext4。盘 owner 在 CPU 8，SDK 在 CPU 9–15。本次未使用 PCIe NVMe 设备。[版本、二进制指纹和运行时间](../../../tests/benchmarks/results/2026-11-22-uring-submit/run.json)
- 每组先预热一轮，六轮正式对照共 184,320 笔 SDK 请求。各次读回都比对用户数据，每笔一次 RPC、一次 spdk blob 数据提交。三种引擎均验证 `O_DIRECT`，无 IO 错误、Busy 重试或 staging copy。基准内的生命周期 journal 为内存 fixture，计时仅覆盖普通 Append 和 Read。[各轮日志和分段计数](../../../tests/benchmarks/results/2026-11-22-uring-submit/logs.tar.xz)
- 两款 uring 二进制均单独链接此前用于对照的实验 bdev，带真实 fsync、强制 direct open 和部分提交计数处理。立即提交版本只在读写 SQE 入队后尝试提交，余下条目仍由轮询处理。此次对照的验收范围是正常读写性能。[复现脚本与补丁](../../../tests/benchmarks/results/2026-11-22-uring-submit/reproduce.tar.gz)

在解开的复现包目录下，使用启用 SPDK 的 Ninja Release 构建运行。设置 `SCRATCH` 为目标存储挂载点的临时目录，`OUT` 为新增的结果目录。

```sh
mkdir -p "$OUT"
python3 variants.py "$BUILD" "$SPDK_ROOT" "$URING_PREFIX" "$PWD/support" "$OUT"
python3 compare.py "$OUT/results" "$BUILD/chunkserver_bench" "$OUT/poll/binary/chunkserver_bench" "$OUT/at_enqueue/binary/chunkserver_bench" --scratch "$SCRATCH"
python3 queue-timing.py "$BUILD" "$SPDK_ROOT" "$URING_PREFIX" "$PWD/support" "$OUT"
python3 observe.py "$OUT/timing/binary/chunkserver_bench" "$OUT/timing-results" --scratch "$SCRATCH"
```
