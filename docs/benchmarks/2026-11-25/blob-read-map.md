# Complete Blob read map size

On November 25, 2026, at 00:23 Beijing time, the production SDK metadata Client opened a 128 GiB Blob through a real MetaServer and a private MySQL 8.4.13 instance on loopback. The fixture included 32 Blobs, each with 256 sealed 512 MiB groups, a 512 KiB EC UAW 8+3 stripe and 14 disk placements including redo. It seeded 131,104 metadata records. The probe checked every group ID, start offset and first physical read route in the returned snapshot. These are encoded sizes for one checked response per operation. The run measured routing metadata and performed no ChunkServer data IO.

| Operation | Returned groups | Response body bytes |
|---|---:|---:|
| GetChunks for one 4 KiB read | 1 detailed group | 4,537 |
| GetChunks for a range spanning eight groups | 8 detailed groups | 35,638 |
| OpenRead for a 128 GiB Blob | 256 compact groups, two response frames in one RPC | 42,488 |

The snapshot's group and slot arrays contain 39,936 bytes of elements. Each group uses two 64-bit fields and fourteen pairs of a 64-bit Chunk ID and a 16-bit disk index. Disk and node strings and endpoint hints appear once per distinct disk in each block. The difference between element bytes and wire bytes includes the target dictionaries, snapshot header, vector length fields and frame ordinals. Heap allocation overhead and transport frame headers are separate. With 128 full 1 GiB groups and the same EC policy, the array elements alone would occupy 19,968 bytes.

The test ran on Linux x86-64 with ext4 on a virtual disk, a 128 MiB InnoDB buffer pool and an unpinned shared host. The Release build used Clang 16, libc++, jemalloc, Photon and MySQL. The working tree was based on `0dc0c5a3c6d1661d608319ef95335abc3501ca51` with the complete read-map changes. The probe binary's SHA-256 was `329ed4a3fd1ff8716de2b7c7655abcc15533b00138d8ba63e33d46acaf9d21e7`. The benchmark on November 24 exercised the earlier paged read-open protocol. [Earlier measurement](../2026-11-24/metaserver-mapping.md)

To repeat the size and correctness check, configure a Release build with `KYTE_BUILD_EXPERIMENTS`, `KYTE_ENABLE_PHOTON` and `KYTE_ENABLE_MYSQL` enabled. Supply test credentials for a disposable MySQL instance.

```sh
cmake --build build-probe --target kyte_metaserver_mapping_probe
python3 tests/ut/mysql_fixture.py build-probe/kyte_metaserver_mapping_probe --check
```

The timing series can be run separately by omitting `--check`. [Probe source](../../../tests/experiments/metaserver_mapping_probe.cc)
