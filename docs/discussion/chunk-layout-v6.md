# Chunk disk layout V6

V6 is a historical format. The current layout uses a per-write sequence number. [V7 disk format](../publish/chunk-layout.md)

The file backend and spdk blob use the same 4096-byte data page. Physical page 0 is the permanent Chunk header. Logical data starts at physical page 1. All integers are little-endian and byte ranges include the lower bound and exclude the upper bound. [Data page encoding](../../include/kyte/protocol/chunk_format.h) · [Permanent header fields](chunk-layout-v5.md#permanent-header-page)

| Bytes within page | Field | Meaning |
|---|---|---|
| `[0,4)` | `crc32c` | Covers the layout version, chunk_id, unique_id, logical page index and bytes `[4,4096)` of the page |
| `[4,6)` | `used` | Valid user bytes, from 1 through 4082 |
| `[6,14)` | `write_time_us` | Unix timestamp in microseconds when the server encoded the pages for this write |
| `[14,4096)` | `payload` | User bytes followed by zero padding |

Each server Append or internal repair PWrite takes one timestamp and writes it to every page it modifies, including a rewritten tail page. Timestamps may repeat or move backward after a clock adjustment. Recovery still determines EOF from all-zero pages, valid lengths and CRCs. [Data page writes](../../src/chunkserver/local_chunk.cc) · [Recovery scan](../../include/kyte/chunk_recovery.h)

```text
page_index       = user_offset / 4082
blob_byte_offset = (1 + page_index) * 4096 + 14 + user_offset % 4082
page_crc32c      = CRC32C(LE64(6) || LE64(chunk_id) || LE64(unique_id)
                          || LE64(page_index) || page[4:4096])
```

Both the permanent header and the Seal footer use layout version 6. The file-DISK identifier is `KYTE-DISK-CHUNK-6` and the Blobstore type is `KyteChunkV6`. V6 requires a volume of the matching format. It cannot mount V5 data directly. A 128 MiB user capacity takes 32,881 data pages, 64 more than V5. Including the header and footer and rounding up to 1 MiB clusters gives a preallocated spdk blob size of 129 MiB. [Capacity calculation](../../include/kyte/protocol/chunk_format.h) · [spdk blob allocation](../../src/chunkserver/spdk_chunk.cc)
