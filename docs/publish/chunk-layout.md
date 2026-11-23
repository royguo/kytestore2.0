# Chunk disk layout

Format version 7 uses 4,096-byte pages and little-endian fields. Each spdk blob reserves physical page 0 for the lifetime of a Chunk. Its header contains the `KYTECHNK` magic, layout version, preallocation flag, logical Chunk ID, local 64-bit `unique_id`, creation time in microseconds, capacity, replica type and EC shard index. The final four bytes contain a CRC32C over the preceding 4,092 bytes. [Chunk header codec](../../include/kyte/protocol/chunk_header.h)

## Data pages

Logical data page 0 starts at physical page 1. Each data page holds up to 4,082 user bytes.

| Byte range | Field | Meaning |
|---|---|---|
| `[0, 4)` | `crc32c` | Binds the page contents to the format version, logical Chunk ID, local instance and logical page index |
| `[4, 6)` | `used` | Number of valid user bytes, from 1 through 4,082 |
| `[6, 14)` | `write_seq_sn` | Nonzero 64-bit write sequence |
| `[14, 4096)` | `payload` | User data followed by zero padding |

```text
page_index       = user_offset / 4082
blob_byte_offset = (1 + page_index) * 4096 + 14 + user_offset % 4082
page_crc32c      = CRC32C(LE64(7) || LE64(chunk_id) || LE64(unique_id)
                          || LE64(page_index) || page[4:4096])
```

Division in the address calculation is integer division. A 128 MiB user capacity requires 32,881 data pages. With one header page, one footer page and 1 MiB allocation clusters, a preallocated spdk blob occupies 129 MiB. [Page codec and capacity calculation](../../include/kyte/protocol/chunk_format.h)

## Write sequence and disk identity

Each nonempty Append assigns one disk-local sequence to all pages it writes, including a rewritten tail. Writes to other Chunks can leave gaps between successive values. In-place page repair skips known damage and authoritative discard ranges when locating its neighbors. It uses the nearest preceding valid page's sequence, or the following valid page's sequence when the preceding one is absent. With neither neighbor available it allocates a fresh sequence. Conflicting neighbor sequences stop repair. [Append](../../src/chunkserver/local_chunk.cc) · [Repair sequence selection](../../src/chunkserver/chunk_repair.cc)

The RPC receiver places Append payload bytes into their final DMA page slots. An unaligned Append copies the published prefix of its first page before recomputing that page's CRC. When an Append extends the same cached tail page, cache maintenance copies the header and newly added suffix. A Read that includes a cached tail pins that immutable page until the TCP send finishes. Only the historical pages need request DMA. A concurrent Append can replace the cached page, and pinned versions still count against the tail cache capacity until their last reader releases them. [Read and Append buffers](../../src/chunkserver/local_chunk.cc) · [Shared page representation](../../include/kyte/chunk_types.h)

At mount, the first available number is the greatest of 1, the startup Unix time in nanoseconds and the previous persistent high-water mark plus one. The disk reserves up to `2^40` numbers at a time and persists the upper bound before serving them. The owner then advances the counter in memory. A restart skips the unused portion of the previous reservation. Sequence exhaustion returns `NoSpace`. [Sequence allocation](../../include/kyte/local_chunk.h) · [Range reservation](../../src/chunkserver/local_chunk.cc)

The disk identity record starts with `KYTE-DISK-2\n` and stores the disk ID, owner node ID, reserved sequence upper bound and checksum. The ChunkServer publishes the metadata directory’s `disk.conf` by syncing a temporary file, renaming it and syncing the directory. SPDK uses the Blobstore type `KyteChunkV7` and persists the identity record on its super spdk blob. [Identity format](../../include/kyte/protocol/metadata_format.h) · [Metadata directory](../../src/service/store_identity.cc) · [SPDK backend](../../src/chunkserver/spdk_chunk.cc)

## Seal and restart

The footer records the footer magic, layout version, logical Chunk ID, sealed length, seal time, local instance ID and a CRC32C. Sealed recovery checks the permanent header and footer. Data reads verify the requested pages. [Footer codec](../../include/kyte/protocol/chunk_format.h)

After loading the disk identity, physical mappings, chunk meta checkpoint and operation journal, startup inspects known Chunks in parallel on the disk owner. `--recovery-io-timeout-us` sets the time allowed for one recovery IO stage and defaults to 5,000,000 µs. Opening a mapped spdk blob, reading the Chunk header, probing the footer and reading each Writable scan batch have independent waits. A successful batch renews the deadline for the next batch. A completed local IO error can be retried up to two times. A read still owned by the device retains its fiber, DMA, handle and IO credit. Retries observe that pending operation. A late completion releases its resources and cannot publish a new state. [Recovery supervisor](../../src/chunkserver/chunk_recovery.cc) · [SPDK inspection](../../src/chunkserver/spdk_chunk.cc)

When local inspection exhausts its attempts, the CS logs the UID and stage, records BrokenReadOnly and continues startup. An interrupted Writable scan exposes its verified prefix through `readable_end`. Reads past that point return ReadPastEnd. A sealed replica retains its journaled size and verifies the page CRC on each read. If the header was unreadable, serving bytes also requires confirming the replica identity. A five-second maintainer recheck can reopen a replica isolated for a transient storage error after completing its inspection and storage barrier. A confirmed checksum or footer failure retains its specific damage evidence for repair. If all device slots remain busy, the RPC endpoint can serve metadata while data IO needs a free slot. Failures mounting the disk or replaying the authoritative journal are disk-level startup failures. [Read bounds and recheck](../../src/chunkserver/local_chunk.cc)

Writable recovery starts at the last data page indicated by the checkpoint EOF hint and includes its predecessor when available. It scans forward, checking page identity, CRC, used length and nondecreasing write sequence. A zero page or a valid short page ends the scan. A damaged page or a sequence decrease marks the replica read-only. A decrease also bounds readable data at the start of the out-of-order page. Recovery establishes an observed prefix, which may include only part of an interrupted Append. [Recovery scanner](../../include/kyte/chunk_recovery.h) · [Recovery publication](../../src/chunkserver/chunk_recovery.cc)

For example, if a zero page follows A and precedes an old page C, recovery stops after A. If a later Append fills the gap with a full page X and the next scan reaches C, a decrease from X to C reveals the stale suffix. A CRC-valid sequence that remains ordered can require comparison with another replica to establish its history. [SPDK AIO restart tests](../../tests/chaos/aio.py)

## Deletion and disk space

Foreground Create and nonempty Append stop at `--stop-writing-capacity-rate=90` by default. The option takes an integer percentage from 1 through 100. Use `KYTE_STOP_WRITING_CAPACITY_RATE` at startup or set `stop_writing_capacity_rate` through the loopback admin `/config` endpoint at runtime. A runtime change applies to new admissions and lasts until restart.

The denominator is the mounted spdk blobstore's usable data clusters. The numerator includes allocated clusters for live, staged and pending-deletion objects. A thin Create needs a header cluster; a thick Create reserves the rounded physical extent including the footer. Before the first storage operation, the server checks the entire request's projected growth and reserves it against concurrent foreground requests. A request may land exactly on the watermark. At or above it, a nonempty Append into an already allocated cluster also returns `NoSpace`. Contention for outstanding reservations can return `Busy`. Reads, empty Appends, Seal, Trim, Delete, reclamation and authorized repair remain available within actual device capacity. Physical reclamation or raising the configured rate reopens write admission. The experimental directory engine uses the data filesystem's occupied and available blocks, excluding free blocks reserved by the filesystem. [Admission](../../src/chunkserver/local_chunk.cc)

Per-disk metrics include `kytestore_chunkserver_disk_usable_bytes`, `kytestore_chunkserver_disk_free_bytes`, `kytestore_chunkserver_disk_stop_writing_percent` and `kytestore_chunkserver_disk_write_watermark_rejections_total`. The periodic `disk_space` log includes the same measurements. [Metrics encoder](../../src/service/metrics_encoder.cc)

The chunk operation journal and chunk meta checkpoint use metadata format 14. Delete flushes a `logical_deleted` record containing the local instance UID before publishing the tombstone. The mandatory local recovery pass visits pending tombstones alongside replicas awaiting a recheck. After current readers release their references, it deletes the spdk blob, confirms durable absence, then flushes a `physical_deleted` record referencing the original logical deletion's `chunk_journal_sn`. Only then can the directory release the slot and accept a new Create for that ID. Replaying either a checkpoint or the journal can resume this sequence, including a restart after the device already freed the object. [Local operations](../../src/chunkserver/local_chunk.cc) · [Recovery](../../src/chunkserver/chunk_recovery.cc)

The directory accounts for live logical EOF bytes and declared live capacity on each state change. Both drop at logical deletion. Physical usage counts allocated spdk blobstore data clusters, including allocations pending deletion and repair objects. Thin replicas consume clusters as they grow. Each chunk meta checkpoint records totals for the logical records it contains and the most recent physical sample. Startup rebuilds logical totals from recovered metadata and samples the mounted device for current physical usage. [Directory](../../src/chunkserver/local_kv.cc) · [Checkpoint](../../src/chunkserver/photon_chunk_meta_checkpoint.cc)

Periodic `disk_space` logs and the `kytestore_chunkserver_disk_logical_used_bytes`, `kytestore_chunkserver_disk_logical_capacity_bytes` and `kytestore_chunkserver_disk_physical_used_bytes` gauges report these values per disk. An unavailable physical sample omits that gauge and sets `physical_known=0` in the log. [Metrics](../../src/service/metrics_encoder.cc)
