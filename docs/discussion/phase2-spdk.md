# Photon owner-thread SPDK ChunkFS

## Current scope

The standalone ChunkServer accepts an AIO image path or a PCIe NVMe URI and uses the same spdk blob layout for both. Malloc is a test fixture. The integration and restart tests run on an AIO image. PCIe attachment is compiled and target parsing is tested. Hardware verification requires a host with an available NVMe controller. [Configuration and examples](../publish/build.md#chunkserver-storage-target)

## Execution and memory

```text
Sdk -> Client C ABI -> ClientCore -> ChunkServerClient -> TCP
  -> PhotonChunkServer -> LocalChunkStore -> PhotonSpdkChunkFS
  -> SPDK Blobstore -> Linux AIO image / PCIe NVMe namespace
                          |
     SPDK completion callback on the same owner OS thread
                          |
              resume request Photon coroutine
```

IO submission, SPDK polling and actual completion callbacks run on the owner.
The SPDK thread is a lightweight context. A Photon coroutine on the owner
polls pending work and yields to other runnable requests. By default the idle
coroutine sleeps for up to 50 µs and a new submission wakes it immediately.
SPDK AIO also supports waiting for completion events on that same owner with
`--spdk-aio-interrupts`. The host configures the owner and helper masks before startup.
Journal, checkpoint and lifecycle workers and DPDK control threads use the helper mask.
Process tests inspect their actual CPU affinity. Explicit NUMA binding and the
single-CPU shared fallback are described in [server configuration](server-configuration.md).

Data pages remain 4096 bytes with 14-byte CRC/valid-size/write-time header and 4082-byte
payload. LocalChunkStore can construct up to 64 adjacent pages directly in a
loaned DMA buffer and issue one Blobstore IO. Reads batch historical full pages
and pin the mutable old tail before any yield. The clean tail cache is disposable.

Default DMA pool: 32 buffers of 64 pages, or 8 MiB, allocated/registered once.
Waiters yield instead of blocking the OS owner. Leases and pending acquisitions
must drain before Close. Ordinary heap memory uses the executable's jemalloc
selection and `kytestore::memory::New<T>`/`MakeUnique<T>` helpers; it does not use
SPDK DMA memory. See [memory and performance](../benchmarks/chunkserver-memory.md#single-node-performance).

This eliminates the former ChunkFS-to-SPDK staging allocation and copy in the
batch path. TCP, page framing, output strings and SDK boundaries still have
copies. It is not an end-to-end zero-copy transport or a claim of no bottlenecks.

## Persistent layout and restart

Shared page/footer, metadata and spdk blob mapping layouts are defined under
`include/kyte/protocol/`; core Chunk records and options are under
`chunk_types.h` and `chunkserver_options.h`. See [code organization](code-organization.md).

Create records the requested logical byte capacity and provisioning policy, and publishes an empty Writable Chunk. The optionless SPDK default reserves eight 1 MiB clusters, with a logical capacity of `(2048 - 2) * 4082 = 8,351,772` bytes. An explicit thick spdk blob reserves enough clusters for its permanent header, logical payload and one footer page. An explicit thin spdk blob allocates its header cluster at Create and the remaining clusters on demand. A write starting at or below capacity can extend past that threshold once. When required, the backend grows the same spdk blob and synchronizes its geometry before writing into the former footer slot. Seal writes the footer in the final physical page. Delete releases the clusters. [Capacity and examples](chunk-pwrite.md)

Explicit first format uses `BS_CLEAR_WITH_WRITE_ZEROES`. Each spdk blob uses `BLOB_CLEAR_WITH_WRITE_ZEROES` to clear released clusters. These policies give the recovery scanner canonical zero pages on reused media. Ordinary startup loads the existing Blobstore. [Backend](../../src/chunkserver/spdk_chunk.cc) [First-format AIO trials](https://github.com/royguo/kytestore2.0/blob/02ffad2431f4a4ec7e44169ccdf2b915c328748d/tests/chaos/results/2026-11-18-chunk-capacity/summary.json)

New Chunks use SPDK's native inline extent descriptors
(`use_extent_table=false`). Separate extent pages consumed two metadata pages per
one-cluster spdk blob under the default one-metadata-page-per-cluster reservation:
the 1040 MiB scale fixture failed at Chunk 520 despite spare data space. Inline
extents allow the same fixture to create and read/write all 1024 Chunks. Existing
extent-table spdk blobs still load; an image created before this change was reopened
and its recovered data verified. The small `spdk_chunk_scale` regression checks
32 one-cluster Chunks without requiring a GiB-sized test device.

The [V7 layout](../publish/chunk-layout.md) reserves slot zero permanently. Its first Append uses the normal batch path.

Checkpoint + lifecycle journal are the authoritative directory, in a filesystem
metadata directory. The `kyte.chunk-identity.v1` xattr binds the Chunk ID and unique_id. Every spdk blob stores its creation options and identity in the first 4 KiB page. The spdk blob designated by `spdk_bs_set_super` stores the disk ID and owning node ID. Recovery verifies both against the host identity and the metadata directory’s disk.conf.
An AIO image inode lock prevents two metadata directories from opening one image
concurrently. Unknown spdk blobs do not become new Chunk IDs.

Create/Seal/Delete use physical metadata/data flush barriers and the shared
lifecycle journal. On Linux the build applies the pinned SPDK AIO patch. Flush uses
`IOCB_CMD_FSYNC` on the existing channel and completes on the same owner. Startup
submits a real flush before format or load. Native AIO errors propagate through the
spdk blob adapter. The AIO bdev requires an `O_DIRECT` image descriptor and fails attachment
if the filesystem rejects it. spdk blob data and Blobstore metadata use that same descriptor.
PCIe NVMe uses its native bdev flush at the same startup barrier. A persistent
device must complete this barrier before recovery may journal a footer-derived Seal.
Ordinary Append and PWrite acknowledge data IO completion. Seal also waits for the device
to flush the data and footer, then for the lifecycle journal to sync.
Trim discards interior pages. Reads of discarded pages can return a CRC error.
[Build patch](../../cmake/spdk-v25.09-aio.patch)

Sealed recovery validates its footer. Writable recovery rechecks the checkpoint tail page, scans forward in batches, and stops at the first zero slot or valid short page. A damaged nonzero page isolates that Chunk. See the [current recovery contract](chunk-meta-checkpoint.md).

Only one SPDK/DPDK initialization attempt is supported per process. Close drains
callbacks and leases before teardown. Failed spdk blob close/unload retains handles
and poller for explicit retry. Destruction with unresolved live resources
terminates rather than silently freeing callback state. Actual NVMe failure
cleanup remains an integration-test task.

## Build and run

Dependencies are external, not vendored: Photon
`2c70e439dd1ca01065ff4412ad465e5a4e1aaa12`, SPDK v25.09
`a2f2a0b2794366fe1e42b97061782aae25119457`, its DPDK submodule
`48b18008507d4d2a1fce37f11f59e6f4bc19a5c1`, libaio 0.3.113 and jemalloc 5.3.0.
CMake uses SPDK's static pkg-config dependency graph, preserving SPDK/DPDK module
registration constructors. These archives are not yet a minimized shipping binary.

```sh
cmake -S . -B build-v2-spdk -DCMAKE_BUILD_TYPE=Release \
  -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=ON \
  -DPHOTON_ROOT=/path/to/photon-build \
  -DLIBAIO_LIBRARY=/path/to/libaio.so \
  -DSPDK_ROOT=/path/to/spdk-v25.09
cmake --build build-v2-spdk -j6
ctest --test-dir build-v2-spdk --output-on-failure

# Fresh scratch image only; format refuses a nonzero device header.
task_spdk_dir=$(mktemp -d "${TMPDIR:-/tmp}/kyte-spdk.XXXXXX")
truncate -s 128M "$task_spdk_dir/device.img"
build-v2-spdk/kytestore_chunkserver "$task_spdk_dir/device.img" 19190 \
  --format-spdk
# After SIGTERM or SIGKILL, reload without --format-spdk:
build-v2-spdk/kytestore_chunkserver "$task_spdk_dir/device.img" 19190
```

AIO defaults its metadata directory to `IMAGE.meta`; `--meta-dir=PATH` overrides
it. A URI such as `nvme://0000:81:00.0/2` selects namespace 2. The default namespace is 1. NVMe requires a dedicated metadata directory, available hugepages and a controller already bound to a supported userspace driver. Formatting requires an explicit `--format-spdk` on a fresh target.

The `--batch-pages=N` and `--io-depth=N` switches accept 1 through 256. The `--no-dma-cache` switch disables buffer caching. The separate `kyte_spdk_demo` uses a volatile malloc device.

Tests include real SPDK callback affinity, batched IO, bounded pool waiters, Trim,
capacity exhaustion, close ownership, persistent C/SDK processes, SIGKILL,
wrong-device metadata, orphan exclusion and corruption/rollback/restart fixtures.
They do not certify a power-cut ordering or hardware performance.

## Sources and licenses

This adapter is newly written project code using upstream public APIs; no SPDK,
DPDK, or Photon implementation source is copied into this directory. External
libraries retain their own copyright notices and licenses:

- [SPDK source/license](https://github.com/spdk/spdk/blob/v25.09/LICENSE), BSD-3-Clause;
  Intel, NVIDIA, and the respective upstream contributors.
- [DPDK licenses](https://github.com/DPDK/dpdk/tree/main/license), primarily
  BSD-3-Clause with file-specific exceptions; preserve notices when distributing.
- [PhotonLibOS license](https://github.com/alibaba/PhotonLibOS/blob/main/LICENSE),
  Apache-2.0, the Photon authors.
- [Blobstore API](https://spdk.io/doc/blob.html),
  [thread API](https://spdk.io/doc/thread_8h.html),
  [bdev API](https://spdk.io/doc/bdev.html).

Source-version header comments and licenses are authoritative for redistribution.
