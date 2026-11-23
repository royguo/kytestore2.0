# Chunk 磁盘布局 V6

此页记录历史格式。当前采用 [V7 写序号布局](../publish/chunk-layout.md)。

文件后端和 spdk blob 使用相同的 4096 字节数据页。物理第 0 页是永久 Chunk header，逻辑数据页从物理第 1 页开始。所有整数按小端编码，字节范围左闭右开。[数据页编码](../../include/kyte/protocol/chunk_format.h) · [永久头页字段](chunk-layout-v5.md#永久头页)

| 页内字节 | 字段 | 含义 |
|---|---|---|
| `[0,4)` | `crc32c` | 覆盖布局版本、chunk_id、unique_id、逻辑页号和页内 `[4,4096)` |
| `[4,6)` | `used` | 有效用户字节数，范围 1 至 4082 |
| `[6,14)` | `write_time_us` | 服务端为此次写入编码数据页时的 Unix 微秒时间 |
| `[14,4096)` | `payload` | 用户数据，未用部分填零 |

一次服务端 Append 或内部修复 PWrite 取一次时间，写入该请求涉及的每个数据页，包括重写的旧尾页。时间可相等，也可能随系统校时回退。恢复继续按全零页、有效长度与 CRC 判定 EOF。[数据页写入](../../src/chunkserver/local_chunk.cc) · [恢复扫描](../../include/kyte/chunk_recovery.h)

```text
page_index       = user_offset / 4082
blob_byte_offset = (1 + page_index) * 4096 + 14 + user_offset % 4082
page_crc32c      = CRC32C(LE64(6) || LE64(chunk_id) || LE64(unique_id)
                          || LE64(page_index) || page[4:4096])
```

永久头页和 Seal footer 的布局版本均为 6。文件盘标识使用 `KYTE-DISK-CHUNK-6`，Blobstore 类型为 `KyteChunkV6`。V6 需要匹配的存储卷，V5 数据不能直接挂载。按 128 MiB 用户容量计算，V6 需要 32,881 个数据页，比 V5 多 64 页。计入永久头页、footer 并按 1 MiB cluster 取整，预分配的 spdk blob 占 129 MiB。[容量计算](../../include/kyte/protocol/chunk_format.h) · [spdk blob 分配](../../src/chunkserver/spdk_chunk.cc)
