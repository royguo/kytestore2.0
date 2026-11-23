# Chunk 容量、Append 和内部修复写

`CreateChunk(id, {capacity, preallocate})` 指定用户容量与物理预留策略。SDK Append 必填 expect_offset；不符时返回本地 EOF、实例、节点和磁盘。内部 Client 的页修复由封存版本和本地坏页记录共同限定。

| 操作 | 容量与 EOF |
|---|---|
| Append | 从 EOF 开始。一笔可以从阈值内或阈值处跨过 capacity。超过后拒绝新的非空 Append。 |
| 内部 Repair(Pages) | 只修复 Sealed、BrokenReadOnly 副本中已记录 CRC 损坏的逻辑页，保留 EOF。 |
| Trim | 只允许处理 Sealed Chunk 的非末尾完整数据页。 |

例如 capacity 为 100 时，先追加 95 字节，再追加 20 字节，两次实写起点为 0 和 95，EOF 为 115。此时继续追加非空数据会失败。封存或标坏后，普通 Append 也会被拒绝。[存储层实现](../../src/chunkserver/local_chunk.cc)

## 当前 spdk blob 的容量与生命周期

| 创建方式 | 物理分配与失败时机 |
|---|---|
| SPDK，`preallocate=true` | Create 使用原生厚 spdk blob，一次预留永久头页、覆盖 capacity 的数据页和一个 footer 页，按簇向上取整。预留失败返回 `NoSpace`。 |
| SPDK，`preallocate=false` | Create 使用原生薄 spdk blob，头页先占用一个数据簇，其余数据簇在写入时分配。虚拟簇数受设备几何约束，超出可用物理空间的写入或写 footer 的 Seal 可能返回 `NoSpace`。 |
| 两种 SPDK 策略 | 若跨阈值的一笔写需要占用原 footer 页，先对同一 spdk blob 调用 `spdk_blob_resize`，持久化新的簇映射，再从原 footer 位置继续写数据。新 footer 留在扩容后 spdk blob 的最后一页。额外需用的空间可能在此时耗尽。Delete 归还数据簇。 |
| 文件后端 | 预分配使用 `fallocate(FALLOC_FL_KEEP_SIZE)`，创建后首槽保存永久头页，逻辑 EOF 为 0。按需分配随实际写入增长。 |

默认 SPDK Create 预留 8 MiB 物理空间，1 MiB 为一簇，扣除永久头页、各数据页的 14 字节页头和 footer 后默认逻辑容量为 8,351,772 字节。显式 `capacity=C` 使用一张永久头页、`ceil(C / 4082)` 张数据页和一张 footer 页。默认文件 Create 使用配置的逻辑容量并按需分配。显式格式化新的 Blobstore 使用 `BS_CLEAR_WITH_WRITE_ZEROES`，使尾部扫描依赖的未写区读回零。已有设备重启走 load。[SPDK 后端](../../src/chunkserver/spdk_chunk.cc) [SPDK Blobstore](https://spdk.io/doc/blob.html)

## 页布局、并发和恢复

- 每张 4096 字节数据页含 14 字节页头与 4082 字节用户数据。逻辑地址 `x` 对应的物理字节为 `(1 + x / 4082) * 4096 + 14 + x % 4082`，除法取整。CRC32C 绑定版本、Chunk ID、unique_id、逻辑页号、有效长度、写序号和数据。
- 从 EOF 写沿用尾页缓存及追加路径。页修复从权威源取回已确认损坏页的有效字节，按目标实例、页号和相邻健康页的写序重建页头，在原 spdk blob 上写回。最后一页以封存长度为界。
- 同 Chunk 的修改串行。Read 使用进入时已发布的 EOF，可与中段覆盖同时执行。同一物理页可见通过 CRC 的旧版或新版，跨多页允许混合。任何一页校验失败，整次读返回错误。在同一条被写请求占用的 RPC 连接上，后续请求仍须等待，重叠读写可使用两条 channel。
- 成功 ACK 表示本次数据 IO 完成。掉电或未确认的多页写可能留下各页有效的新旧组合。Writable 重启按后端可验证的尾部恢复 EOF，Sealed 通过 footer 验证长度和封存时间。只按恢复后的 EOF 判断能否继续增长，因此实际数据丢失使 EOF 回退到 capacity 以内时，允许再次增长。普通 Append 不写生命周期 journal；正式修页在同步读回后记录剩余损坏范围。[页格式](../../include/kyte/protocol/chunk_format.h) [AIO 故障与重启用例](../../tests/chaos/aio.py)

## 历史 SPDK AIO 覆盖写实验

在 `/data00/tmp` 的 6 个新建 O_DIRECT 镜像上，先通过现有 ChunkServer RPC 写入 4 个完整逻辑页和 77 字节尾部，然后关闭服务。探针通过相同的 ChunkFS、spdk blob 和页 CRC 代码定点覆盖，最后启动独立 ChunkServer 从原盘读回。

- 3 次完整覆盖均通过。修改包括一个整页，以及跨另一页边界的 13 字节（前页末 5 字节、后页首 8 字节）。服务读回的 16,437 字节全部与独立预期相同。每个镜像内的 spdk blob ID、分配簇数、Chunk 长度、生命周期 chunk_journal_sn 和 journal 字节均保持稳定。
- 3 次在两次整页覆盖之间强杀探针。重启均读到第一张目标页的新值、第二张目标页的旧值，RPC 成功且 CRC 全部通过。实验验证的是原位写和进程中断语义。真实断电、直通 NVMe 原子写能力和随机写性能尚需独立验收。

```bash
# Build the probe with Photon, SPDK and KYTE_BUILD_EXPERIMENTS enabled.
# Build chunkserver_chaos with KYTE_ENABLE_FAULT_INJECTION enabled.
python3 tests/experiments/probe_blob_overwrite.py \
  --probe EXPERIMENT_BUILD/kyte_blob_overwrite_probe \
  --chaos-server CHAOS_BUILD/chunkserver_chaos --data-dir /data00/tmp
```

每个镜像的 spdk blob ID、簇数、chunk_journal_sn、读回数据和 journal 摘要已归档。[原始结果](../../tests/experiments/results/2026-11-18-blob-overwrite.json) [实验驱动](../../tests/experiments/probe_blob_overwrite.py)

在同一命令后加 `--mode aligned` 可运行 4 KiB 逻辑 offset 实验。三个独立镜像分别从逻辑 4096 写入 8192 字节，覆盖三张物理页，只读取了两张边界旧页。随后在 8192 和 16384 各改 13 字节，后者命中已有部分尾页，每次只读一张旧页。重新启动服务后，全部 16,437 字节与预期相同，长度、spdk blob 和 journal 均保持稳定。另对当时的 wire v3 做了三次回环验证。在 EOF 为 4096 的 Append 协程延迟恢复期间，第二条连接都能在 ACK 前读取旧尾，超出已发布 EOF 的读返回 `ReadPastEnd`。当前 ACK 的 Offset 槽三次均为 0。这些测量覆盖早期 spdk blob 定点 IO 和 Append 路径。正式修页的现行契约见[副本修复](../publish/replica-repair.md)。[本次原始数据](../../tests/experiments/results/2026-11-18-aligned-pwrite.json)

`--mode byte-offset` 在另外三个独立镜像上验证任意字节地址。三次从 4089 写 2 字节均读改写两张页。故意损坏第二页的旧 CRC 时，探针在提交前拒绝写，两张物理页都与故障注入前的预期字节一致（复原注入位后比较）。从 8180 写 4090 字节时，每次写一张页、读零张旧页。各轮还覆盖同页单字节、同长度改尾、从中段跨 EOF、从非对齐 EOF 连续写以及零长度写。按可读零的间隙方案，从长度 24,629 跳至位置 600,001 写 1 字节，要填充 575,372 字节的零，实际写了 141 张物理页，分成 4 次 `WritePages` 提交。三个镜像分别重开 ChunkServer 后，按生产 Read RPC 逐字节核对全部 600,002 字节，spdk blob ID、分配簇数和生命周期 journal 均稳定。[字节寻址实验记录](../../tests/experiments/results/2026-11-18-byte-pwrite.json)
