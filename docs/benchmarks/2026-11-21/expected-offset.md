# 必填 Append offset 与封存裁决的前台 IO 对照

2026-11-21 北京时间。基线为从 `c32eb6d` 单独导出、重新构建的 Release，候选为同一基线上的本次工作区。两边都关闭故障注入和覆盖率，使用同一套 Photon、SPDK、jemalloc。每轮在 `/data00/tmp` 新建独立 spdk blobstore AIO 镜像，基准验证活动镜像写描述符为 O_DIRECT。

运行链路为 C++ SDK → C ABI → ClientCore → 本机 TCP → ChunkServer → spdk blob。模式 `chunks`，4 个生产者各写一个 Chunk，2 条 Client 连接，聚合上限 64，进程绑核 0–7。4 KiB 每轮共 1,536 次 Append 和 1,536 次逐字节校验的 Read。1 MiB 每轮各 96 次。每个尺寸两版分别预热一轮，再交替次序跑五组，表内为各轮指标的中位数。设备提交数是基准采集窗口的 SPDK 计数。生命周期使用基准内存实现，表中没有测量 Seal 的同步耗时。

| 请求 | 基线 / 候选 MiB/s | 基线 / 候选 p50 µs | 基线 / 候选 p99 µs | 每轮提交数（基线 / 候选） |
|---|---:|---:|---:|---:|
| 4 KiB Append | 11.68 / 11.79 | 1,294.32 / 1,268.66 | 2,115.01 / 2,170.69 | 1536 / 1536 |
| 4 KiB Read | 16.78 / 17.32 | 853.11 / 835.56 | 1,696.32 / 1,651.38 | 1536 / 1536 |
| 1 MiB Append | 188.07 / 188.59 | 22,328.50 / 22,319.40 | 23,369.20 / 23,774.80 | 480 / 480 |
| 1 MiB Read | 178.72 / 178.78 | 22,363.20 / 22,325.90 | 23,613.30 / 25,121.60 | 480 / 480 |

4 KiB Append 在这组测量中吞吐增加 0.9%，p99 增加约 56 µs。1 MiB Append 吞吐增加 0.3%。两种尺寸的正常写提交数均相同。1 MiB Read 的 p99 从 23.61 ms 升至 25.12 ms，每轮只有 96 个读样本。此处记录端到端观测，尚无足够数据将尾延迟差异归因到单一模块。[五组原始数据](expected-offset-samples.csv)

| 二进制 SHA-256 | 基线 | 候选 |
|---|---|---|
| chunkserver_bench | `de53f3c2740cf337fe15ef69694955da963c76d3bfe56a00691826aeee52ad44` | `220ca46f7bc60dd60b16ae9d91a37f318a2046ab049ac8caa1d4824d71f7cc2a` |
| libkytestore_client | `4670ef1c1ff5b1dbb15d506ddbd50d6871f353aec6f873a20babe9c085189266` | `a14f117c8aaf2075f45e47755d2203bd03bb216ff0571a01bdbc5aa6606dcbee` |

复现时每轮为 `--directory` 指定新的空目录。每个尺寸交替运行两个构建，并将其各自的共享库目录加入 LD_LIBRARY_PATH。

```sh
taskset -c 0-7 "$BUILD/chunkserver_bench" --backend spdk-aio --directory "$EMPTY_AIO_DIR" \
  --mode chunks --threads 4 --channels 2 --batch 64 --bytes 4096 --iterations 384
# Use --bytes 1048576 --iterations 24 for the 1 MiB cases.
```
