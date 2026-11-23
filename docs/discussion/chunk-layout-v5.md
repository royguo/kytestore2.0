# Chunk 磁盘布局 V5

本文记录 V5 的格式与实测。当前格式见 [V7 数据页布局](../publish/chunk-layout.md)。

V5 为每个 Chunk 永久保留第一个 4 KiB 物理页存放创建信息。用户数据从第二个物理页开始。文件后端和 spdk blob 使用相同的头页和数据页编码。所有区间左闭右开，整数小端编码，校验使用 CRC32C Castagnoli。[数据页与 footer](../../include/kyte/protocol/chunk_format.h) · [永久头页](../../include/kyte/protocol/chunk_header.h)

## 永久头页

文件和 spdk blob 的第 0 页使用同一编码。Create 一次写入整页，Append、内部修复写、Seal 和 Trim 均跳过此页。头页保存创建信息，最新 EOF 和生命周期状态由 Chunk 目录、journal 和恢复扫描维护。

| 字节区间 | 字段 | 编码与含义 |
|---|---|---|
| `[0,8)` | `magic_number` | 固定字节 `4B 59 54 45 43 48 4E 4B`，即 ASCII `KYTECHNK` |
| `[8,12)` | `layout_version` | u32，取值 5 |
| `[12,16)` | `flags` | u32，bit 0 为创建时的 `preallocate`，其余位为 0 |
| `[16,24)` | `chunk_id` | u64，上层分配的逻辑 Chunk ID |
| `[24,32)` | `unique_id` | u64，本次本地物理副本的创建标识 |
| `[32,40)` | `create_time_us` | u64，ChunkServer 创建该物理副本时的 Unix 时间，单位微秒 |
| `[40,48)` | `capacity_bytes` | u64，创建时指定的用户字节容量 |
| `[48,50)` | `replica_type` | u16，固定枚举，0 保留，1 为 `replica_1`，2 为 `replica_3`，3 为 `ec_6_3` |
| `[50,52)` | `ec_shard_index` | u16，完整副本填 `0xffff`。对 `ec_6_3`，0 至 5 标识数据分片，6 至 8 标识校验分片 |
| `[52,4092)` | `reserved` | 写零 |
| `[4092,4096)` | `header_crc32c` | u32，覆盖 `[0,4092)`，包括保留区 |

每次物理创建使用 Linux `getrandom` 生成非零的 64 位 `unique_id`。同 ID 删除后重建会重新取值，重启从 Create journal 或 checkpoint 读回原值。目录用 `(chunk_id, unique_id)` 识别本地实例。创建时间取 Unix 微秒。journal V9 和 chunk meta checkpoint V8 记录创建标识、容量、分配策略与副本类型。[创建标识生成](../../src/chunkserver/chunk_header.cc) · [元数据编码](../../include/kyte/protocol/metadata_format.h)

本节记录 V5 时的分片标签。当前内部 Client 在 Create 时传递已确定的物理角色与 EC 分片号；公开 Chunk 创建参数为容量和预分配，Blob 的创建契约决定副本模式。独立创建的 Chunk 使用 replica_1。重建时目标使用本地新实例的 header 和 CRC 上下文。[现行 SDK 接口](client-library.md)

## 数据区和封存页

```text
文件或 spdk blob 内的偏移
0          4096         8192
| 头页     | 数据页 0   | 数据页 1   | ... |
```

每个数据页使用 `[0,4)` 存 CRC32C，`[4,6)` 存 u16 有效长度，`[6,4096)` 存最多 4090 字节用户数据，未用尾部填零。页号始终指逻辑数据页号，从 0 起算。下式给出对象内的位置，至设备 LBA 的映射由 Blobstore 管理。

```text
page_index        = user_offset / 4090
blob_byte_offset  = (1 + page_index) * 4096 + 6 + user_offset % 4090
page_crc32c       = CRC32C(LE64(5) || LE64(chunk_id) || LE64(unique_id)
                           || LE64(page_index) || page[4:4096])
```

文件在 `(1 + ceil(logical_eof / 4090)) * 4096` 放置 Seal footer。spdk blob 在当前逻辑大小的最后一个 4 KiB 槽放置 footer，Create 预留该槽，Seal 时才写。footer 的 `[0,4)` 存覆盖 `[4,4096)` 的 CRC32C，`[4,8)` 为零，`[8,32)` 存补零的 `KYTE-SEALED-1`。随后以 u64 依序存 `layout_version`、`chunk_id`、`logical_eof`、`seal_time`、`unique_id`，`[72,4096)` 为零。普通 Append 沿用连续 DMA 页提交。

## Create 和重启

Create 先使 spdk blob 映射和头页持久化，再持久化 Create journal，最后发布内存目录。底层物理写的次数还受 Blobstore 分配映射影响。spdk blob 的映射 xattr 保存 `chunk_id`、`unique_id` 和 CRC32C，随原生创建一同提交。打开时用目录中的预期身份和创建选项检查头页。头页的 CRC 或身份不符时隔离该 Chunk。磁盘格式由 spdk blob 的 store type 或文件后端的盘标识声明，V5 只打开匹配的存储。

永久头页在空 Chunk 和非空 Chunk 中完全相同。恢复先从 `chunk_meta_checkpoint` 和 `chunk_op_journal` 得到目录。对 Sealed 校验本代 footer。对 Writable，在可能已落 Seal footer 的位置检查本代封存记录，再从 checkpoint 提示的最后一个用户数据页向后扫描。提示长度为 0 时从物理第 1 页开始。整张零物理页截定 EOF，有效短页给出页内 EOF，非零坏页或错代 footer 使 Chunk 进入 Broken。已 Seal 的合法 Trim 保留头页、footer 和封存长度。[现有 EOF 扫描策略](../../include/kyte/chunk_recovery.h)

首个 Append 从数据槽 1 开始，按普通数据批次提交。Create 已将头页持久化，因此该 Append 省去 V4 为替换 EMPTY 标记所需的单独 flush。薄分配跨入新的 cluster 仍须持久化原生分配映射，扩容和 Seal 也有各自的持久化边界。[AIO 重启与故障验证](../../tests/chaos/aio.py)

## spdk blob 分配策略

两种策略共用上面的页格式，选择粒度为每次 Create。区别是从 Blobstore 空闲池领取数据 cluster 的时点。[SPDK Blobstore 分配说明](https://spdk.io/doc/blob.html#blob_pg_thin_provisioning)

| | 预分配（thick） | 薄分配（thin） |
|---|---|---|
| Create | 为初始容量一次占用数据 cluster，空间不足时 Create 可直接失败 | 建立逻辑范围。V5 写永久头页会占第一个 cluster，其余按需领取 |
| Append | 在已预留范围内直接写数据。按现有规则跨过初始容量时，扩容仍可能需要新空间 | 首次写入尚未分配的 cluster 时，同时分配空间并持久化映射，空间不足时该笔写可能返回 `NoSpace` |
| 适用负载 | 创建后大概率顺序写满，关心写入时延和容量预留 | 许多 Chunk 长期为空或只写少量，希望按实际占用计费 |

当前 SPDK 后端上，`Sdk::CreateChunk(id)` 采用预分配。显式传正容量后采用调用方的 `preallocate`，仅填 `capacity` 时该 bool 默认为 false。调用 `sdk.GetChunkInfo(id, info)` 成功后，`info.preallocate` 给出这个 Chunk 的创建策略。V5 薄分配空对象的永久头页占用第一个数据 cluster。[SDK 入口](../../include/kytestore/sdk.h) · [显式选项](../../include/kytestore/chunk_options.h) · [SPDK 后端默认值](../../include/kyte/spdk_chunk.h) · [Blobstore 创建参数](../../src/chunkserver/spdk_chunk.cc) · [空间耗尽测试](../../tests/chaos/aio.py)

按 128 MiB 用户容量和 1 MiB cluster 估算，V5 使用 1 个头页、32,817 个数据页和 1 个 footer 槽，预分配每个仍占 129 MiB 的数据 cluster。V5 的空 Writable 薄分配 Chunk 写完头页后占 1 MiB。六万个这样的空对象约占 58.6 GiB，另计 Blobstore 元数据。空薄分配对象若执行 Seal，位于另一个 cluster 的 footer 也会触发该 cluster 的分配。

### Thin 首次写入与预创建

SPDK 首次写入未分配的 cluster 时，先分配物理空间并持久化映射，再提交用户数据。当前 ChunkServer 共享一个 spdk blob IO channel。SPDK v25.09 在该 channel 的 `need_cluster_alloc` 队列里协调并发分配。多个 Chunk 同时进入未分配区域时会互相等待，已经映射的普通读写可以继续提交。Photon 请求协程等回调时让出 owner。设备队列和在途资源仍由这些请求共享。[SPDK 分配队列](https://github.com/spdk/spdk/blob/a2f2a0b2794366fe1e42b97061782aae25119457/lib/blob/blobstore.c#L2846-L2854) · [已映射页的提交](https://github.com/spdk/spdk/blob/a2f2a0b2794366fe1e42b97061782aae25119457/lib/blob/blobstore.c#L3168-L3226) · [ChunkServer IO 提交与等待](../../src/chunkserver/spdk_chunk.cc)

在上一版 V4 上用三轮独立的 `/data00` SPDK AIO 镜像测量 128 MiB Chunk。先写满首个 cluster，再交替测量厚、薄分配对象跨入下一个 cluster 的 Append 和紧随其后的同尺寸 Append。每笔用户数据 65,440 B，恰好覆盖 64 KiB 物理页。下表为本地 SDK 端到端耗时，每格为 P50 / P95，单位毫秒。并发 1 和 4 的每格分别有 96 和 384 笔样本。全部 Append 返回位置和数据回读均已核对。[逐轮分布与实验条件](../../tests/experiments/results/2026-11-19-thin-cluster-allocation.json)

| 同时写入的 Chunk 数 | 薄分配，进入新 cluster | 薄分配，同 cluster 继续写 | 预分配，进入同样的边界 |
|---|---|---|---|
| 1 | 1.28 / 1.70 | 1.06 / 1.40 | 0.94 / 1.26 |
| 4 | 2.06 / 3.04 | 1.22 / 1.67 | 1.35 / 1.85 |

单并发另测了 36 次厚分配和 36 次薄分配的 128 MiB Create，中位数分别为 4.05 ms 和 3.91 ms。这两项都包含 Chunk 身份持久化和 Create journal；两者的差值不能直接推算备用 spdk blob 池的收益。[实测结果](../../tests/experiments/results/2026-11-19-thin-cluster-allocation.json) · [实际物理 IO](../../tests/experiments/results/2026-11-19-chunk-header.json)

建议大 IO 顺序写的 Chunk 使用预分配。上层提前知道下一 Chunk ID 时，可以在当前 Chunk 仍有空间期间发起下一 Chunk 的正常 Create，所需副本创建成功后再发布给写入端。这样数据切换时，物理分配、真实头页和 Create journal 均已完成。

当 ID 只能在请求到达后确定，且实测 Create 延迟超出业务目标时，再评估每盘有字节上限的备用厚分配 spdk blob 池。命中只省去原生分配，前台仍须绑定真实 ID 和本次创建标识，持久化映射、头页和 journal 后才能发布。空闲 blob 上的 cluster 归它自己所有，无法替正在增长的另一个薄分配 blob 完成本次分配。备用对象必须能与孤儿区分；池空可走普通 Create，低磁盘余量时停止补充。maintainer 统一调度，少量、限速的补充任务在原 SPDK owner 上执行。[现有 Create 顺序](../../src/chunkserver/local_chunk.cc) · [孤儿对账](../../src/chunkserver/spdk_chunk.cc) · [维护任务入口](../../src/service/chunkserver_host.cc)
