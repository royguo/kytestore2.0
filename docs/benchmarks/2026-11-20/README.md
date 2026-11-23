# 2026-11-20 Internal Client 读取 128 MiB Sealed Chunk

2026-11-20 17:58:01–17:58:15（北京时间）。测量修复源端按窗口读取同一个 Chunk 的吞吐和返回数据完整性。客户端和服务端均使用 `main` 的工作区代码，基准提交为 `9b64a11bd64728d18d545a1071ff3d5257b6014b`，含本地 layout v7 改动。服务端为 Release，启用 Photon、SPDK 和 jemalloc，关闭故障注入。服务端、实际运行的客户端及所链接 RPC 静态库的 SHA-256 见[原始记录](../../../tests/experiments/results/2026-11-20-internal-replica-read.json)。

V12 生命周期与修复发布的三轮回归见[V12 性能记录](lifecycle-v12.md)。

新一轮混沌覆盖同 ID 重建、旧 spdk blob 回收和 EC 输入版本，附 128 MiB 修复的独跑及同盘争用数据。[单机混沌与修复性能](replica-soak.md)

本日另有完整修复端到端对照，包含页修复、整块替换、EC(6,3) 和前台时延。[修复性能报告](replica-repair.md)

## 方法

在 KVM 客机（Xeon Platinum 8582C，Linux 5.15.120）上，服务端绑定 CPU 0，客户端绑定 CPU 1，通过 TCP 回环读同一个 Chunk。`/data00` 为 `/dev/vdb` 上的 ext4。使用独立的 320 MiB SPDK AIO 镜像，启动时核对镜像写入文件描述符的 `O_DIRECT`。请求超时 30 秒，关闭周期性 chunk meta checkpoint。初次格式化时出现一次元数据回调等待日志，开始监听后运行测量。[AIO 启动与校验入口](../../../tests/chaos/aio.py)

创建一个容量 128 MiB、薄分配的 Chunk，按 4 MiB 连续 Append 伪随机数据，随后 Seal 并核对 EOF。每种窗口分别用 `InternalChunkClient::Read` 返回字符串，及底层标为 Internal 的 `ChunkServerClient::ReadInto` 读入调用方复用的缓冲区。每种组合顺序读完整块三遍，两种 API 交替先后，QD 为 1，期间没有其他前台流量。数据刚写完，没有额外清缓存。表中吞吐只累加各次 RPC 调用的墙钟时长，每次返回后另外逐字节核对原始输入。

## 结果

| 逻辑窗口 | 每轮 RPC 数 | Read 中位数（MiB/s） | ReadInto 中位数（MiB/s） |
|---|---:|---:|---:|
| 4 MiB | 32 | 182.2 | 182.2 |
| 16 MiB | 8 | 182.0 | 182.5 |
| 64 MiB | 2 | 174.5 | 192.3 |

18 次全量读取共核对 2,304 MiB，全部一致，读取过程中没有重试。另向 `InternalChunkClient::Read` 请求 64 MiB + 1 B，返回 `request_too_large`。4 MiB 与 16 MiB 的单连接吞吐接近。本次计时覆盖源盘读取、服务端与 TCP 回包、客户端收包校验，跨机网络、目标盘写入和并发前台请求的延迟仍需分别测量。[逐轮耗时、参数与产物指纹](../../../tests/experiments/results/2026-11-20-internal-replica-read.json)
