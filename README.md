# KyteStore

[![Full unit tests on main](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)

KyteStore is a general-purpose distributed BLOB storage system that can power your database, object store, and more.

Build from a source release or from `main`. [Releases](https://github.com/royguo/kytestore2.0/releases) · [Build from source](#build-from-source) · [Deploy a single-node cluster](#deploy-a-single-node-cluster)

## Blob API

A Blob is a named, append-only byte stream. Open it by its stable ID after creation or name lookup. Applications link `KyteStore::sdk` and supply RootServer addresses. The APIs below track `main`. [SDK guide](docs/publish/sdk.md#blob-interface) · [C++ interface](include/kytestore/blob_sdk.h) · [C interface](include/kytestore/c/blob.h)

| Operation | C++17 | C11 |
|---|---|---|
| Connect and open | `Initialize`, `OpenBlob` | `kytestore_blob_client_init`, `kytestore_blob_open` |
| Create, look up, inspect | `CreateBlob`, `LookupBlobId`, `StatBlob` | `kytestore_blob_create`, `kytestore_blob_lookup_id`, `kytestore_blob_stat` |
| Append | `Append`, `AppendAsync` | `kytestore_blob_append` |
| Read one range | `PRead`, `PReadAsync` | `kytestore_blob_pread` |
| Read several ranges | `MultiPRead`, `MultiPReadAsync` | `kytestore_blob_multipread` |
| Publish and close | `Sync`, `Close` | `kytestore_blob_sync`, `kytestore_blob_close` |
| Truncate tail or release prefix | `TruncateBlob`, `FTruncateBlob` | `kytestore_blob_truncate`, `kytestore_blob_ftruncate` |
| Manage names | `HardLinkBlob`, `RenameBlob`, `ListBlobNames`, `ListBlobs` | `kytestore_blob_hard_link`, `kytestore_blob_rename`, `kytestore_blob_rename_with_mode`, `kytestore_blob_list_names`, `kytestore_blob_list` |
| Unlink or delete | `UnlinkBlob`, `DeleteBlob` | `kytestore_blob_unlink`, `kytestore_blob_delete` |
| Release local resources | `BlobHandle` and `Sdk` destructors | `kytestore_blob_handle_release`, `kytestore_blob_client_release` |

Create accepts an optional `expected_blob_size_bytes` hint for writer placement. An omitted hint plans up to 4 GiB at a time. Append can grow beyond the estimate up to the Blob capacity.

In C, a null completion callback makes Append and the read calls synchronous. Sync publishes the acknowledged EOF and keeps the writer open. Close publishes the final EOF and releases the writer. Readers can fetch either publication immediately. [Completion and visibility rules](docs/publish/sdk.md#blob-interface)

### Asynchronous random read

`random_read RS_HOST:PORT BLOB_NAME` samples two byte offsets from the retained range of an existing Blob. One asynchronous request returns both values. The buffers and completion stay alive until the result arrives.

```cpp
#include <kytestore/sdk.h>

#include <future>
#include <iostream>
#include <random>
#include <utility>

class Completion final : public kytestore::BlobCompletion {
 public:
  std::promise<kytestore::Status> result;  // Signals final I/O status to the application thread.
  void Done(kytestore::Status status) noexcept override {
    auto signal = std::move(result);
    signal.set_value(std::move(status));
  }
};

int main(int argc, char** argv) {
  if (argc != 3) return 2;
  kytestore::Sdk sdk;
  kytestore::BlobId id{};
  kytestore::BlobStat stat{};
  kytestore::BlobHandle reader;
  auto s = sdk.Initialize({argv[1]});
  if (s.ok()) s = sdk.LookupBlobId(argv[2], id);
  if (s.ok()) s = sdk.StatBlob(id, stat);
  if (s.ok()) s = sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader);
  if (!s.ok()) return 1;
  if (stat.first_valid_offset == stat.used_size_bytes) return 0;

  std::random_device rng;
  std::uniform_int_distribution<uint64_t> pick(stat.first_valid_offset, stat.used_size_bytes - 1);
  unsigned char bytes[2]{};
  kytestore::BlobReadRange ranges[] = {{pick(rng), &bytes[0], 1, 0, {}}, {pick(rng), &bytes[1], 1, 0, {}}};
  Completion done;
  auto finished = done.result.get_future();
  s = reader.MultiPReadAsync(ranges, 2, done);
  if (!s.ok()) return 1;  // Only admitted requests deliver a callback.
  if (!finished.get().ok()) return 1;
  for (size_t i = 0; i < 2; ++i) {
    if (ranges[i].bytes_read != 1) return 1;  // The retained range may have changed since StatBlob.
    std::cout << ranges[i].offset << ' ' << static_cast<unsigned>(bytes[i]) << '\n';
  }
}
```

[Build this example and create a sample Blob](docs/publish/sdk-examples.md#build-and-run)

## Architecture

```mermaid
sequenceDiagram
    participant SDK as Application / Blob SDK
    participant RS as RootServer
    participant MS as MetaServer
    participant DB as SQL metastore
    participant CS as ChunkServers
    participant Disk as Disk per CS

    CS->>RS: Register node, disk and endpoint
    RS->>DB: Persist membership
    CS->>MS: Report disk session
    SDK->>RS: Discover MetaServer
    RS-->>SDK: Service endpoints
    SDK->>MS: Open Blob and request group routes
    MS->>DB: Read mappings or acquire writer lease
    MS-->>SDK: Chunk group routes
    opt Missing disk address
        SDK->>RS: Resolve node and disk IDs
        RS-->>SDK: ChunkServer endpoint
    end

    loop Read or append on a cached group
        SDK->>CS: Read or append on selected units
        CS->>Disk: ChunkFS I/O via SPDK blobstore
        Disk-->>CS: I/O completion
        CS-->>SDK: Verified bytes or append receipt
    end
```

Solid arrows show requests and dashed arrows show replies. RootServer tracks services and disks. MetaServer owns Blob names, placement and writer leases. With a cached group route, the SDK transfers payloads directly to the ChunkServers. [RootServer](docs/publish/rootserver.md) · [MetaServer](docs/publish/metaserver.md)

## Limitations

| Resource | Current limit |
|---|---|
| Blob capacity | From 1 byte to 128 GiB of retained data per Blob. Releasing a prefix frees capacity while preserving absolute offsets. |
| Blob name | 1–1,024 bytes, with no embedded NUL. |
| Writers | One active append handle per Blob. Multiple read handles can coexist. |
| Data deadlines | Append and read default to 300 ms each. Both the SDK defaults and individual calls can override them. An unresolved Append returns `OutcomeUnknown`. [Write receipts](docs/publish/sdk.md#data-deadlines-and-write-receipts) |
| Request size | 64 MiB per Append or PRead. MultiPRead accepts up to 128 ranges totaling up to 64 MiB. |
| Write alignment | Replica and EC_UAW accept byte-granular appends. EC_AW requires whole logical stripes. |

## Core technologies

- **Chunk storage.** One ChunkServer per disk runs requests to completion on Photon coroutines. ChunkFS checks page CRCs and reuses DMA buffers for eligible zero-copy I/O. SPDK blobstore uses direct AIO against the disk image. The default Chunk capacity is 64 MiB. [Chunk layout](docs/publish/chunk-layout.md)
- **Data protection.** The SDK writes replicas or Reed–Solomon data and parity units. The standard build uses Intel ISA-L for encoding. EC_UAW protects a partial stripe with redo. Reads can switch replicas or reconstruct missing EC data. [Protection modes](docs/publish/sdk.md#redundancy-at-blob-creation) · [Repair](docs/publish/replica-repair.md)
- **Metadata.** RootServer and MetaServer use the metastore module for transactions against an operator-supplied PostgreSQL database by default. Local builds and CI use PostgreSQL. [Metastore](docs/publish/metastore.md)

## Benchmarks

Browse results by workload and tested revision in the [benchmark archive](docs/benchmarks/README.md).

## Build from source

Run these commands from the top of an extracted source archive or a Git checkout on **Ubuntu 24.04 x86-64**. This is the production configuration used by CI, with Clang 16, libc++, PostgreSQL and SPDK AIO.

```sh
sudo bash scripts/ci/install-ubuntu-deps.sh
export CMAKE_BUILD_PARALLEL_LEVEL=8
deps="$HOME/.local/kytestore-deps"
export KYTESTORE_PREFIX="$HOME/.local/kytestore"
bash scripts/ci/build-ut-deps.sh "$deps"
bash scripts/ci/build-linux.sh install "$deps" "$PWD/build-release" "$KYTESTORE_PREFIX"
"$KYTESTORE_PREFIX/bin/chunk_tools" --version
```

Build the pinned dependencies once into an empty directory. Reuse it for builds with the same pins and keep it in place while using this installation. The prefix contains `bin/`, `lib/` and `include/`. To build a self-contained directory for other compatible Linux hosts, use the optional local bundle procedure from a Git checkout. [Local bundle and other build options](docs/publish/build.md#relocatable-linux-bundle) · [Test guide](tests/README.md)

## Deploy a single-node cluster

Provide a writable PostgreSQL database and an account that can create the RS and MS tables in its public schema. Set `KYTE_PG_PASSWORD` in the environment of the control-plane processes. The commands below share one shell and use loopback addresses. [Metastore settings](docs/publish/metastore.md)

```sh
export PATH="$KYTESTORE_PREFIX/bin:$PATH"
export KYTE_PG_HOST=127.0.0.1 KYTE_PG_PORT=5432
export KYTE_PG_DATABASE=kytestore KYTE_PG_USER=kyte
export KYTE_RS_CLUSTER_ID=7401 KYTE_RS_ENDPOINT=127.0.0.1:9700
kytestore_rootserver schema apply
kytestore_rootserver serve --listen=127.0.0.1 --port=9700 &
```

Once RS logs `RootServer membership ready`, apply the MS schema and start MS. It discovers the cluster namespace through RS.

```sh
kytestore_metaserver schema apply --rootserver-endpoints="$KYTE_RS_ENDPOINT"
kytestore_metaserver serve --rootserver-endpoints="$KYTE_RS_ENDPOINT" --port=9800 &
```

Initialize one **new** disk image on a persistent filesystem that supports direct I/O. Set `KYTE_DISK_PARENT` to choose its parent directory. Keep the printed path for restarts.

```sh
disk=$(mktemp -d "${KYTE_DISK_PARENT:-$HOME}/kytestore-demo.XXXXXX")
echo "$disk"
export KYTE_DISK_DATA_DIR="$disk/data" KYTE_DISK_META_DIR="$disk/meta" KYTE_NODE_CONFIG_DIR="$disk/node"
mkdir -p "$KYTE_DISK_DATA_DIR" "$KYTE_DISK_META_DIR" "$KYTE_NODE_CONFIG_DIR"
fallocate -l 256M "$KYTE_DISK_DATA_DIR/device.img"
kytestore_chunkserver 19000 --rootserver-endpoints="$KYTE_RS_ENDPOINT" --admin-port=19001 --format-spdk &
```

When CS logs `registered node=` and MS logs `MetaServer bound namespace_id=`, check the disk with `chunk_tools status --admin 127.0.0.1:19001`. Use the exported `KYTESTORE_PREFIX` and `KYTE_RS_ENDPOINT` to build the SDK examples, create a single-replica Blob and read it back. [Build and run the examples](docs/publish/sdk-examples.md#build-and-run)

On subsequent starts, use the same three disk and node paths and run `kytestore_chunkserver 19000 --rootserver-endpoints="$KYTE_RS_ENDPOINT" --admin-port=19001`. Reserve `--format-spdk` for first initialization. On multiple hosts, use reachable service addresses, one CS per disk and one shared node configuration directory per host. [RootServer deployment](docs/publish/rootserver.md) · [MetaServer deployment](docs/publish/metaserver.md) · [ChunkServer disk settings](docs/publish/build.md#chunkserver-storage-target)

## Contributing

Contributions are welcome. A reproducible storage failure, a workload that exercises a difficult access pattern, or a documentation fix are all good ways to begin. Open an issue to discuss a design, or send a focused pull request with the tests that exercise it. [Contribution guide](CONTRIBUTING.md) · [Open issues](https://github.com/royguo/kytestore2.0/issues)

## License

KyteStore is licensed under the GNU Affero General Public License, version 3 only (`AGPL-3.0-only`). Commercial use and hosting are permitted under its terms. Section 13 explains how a modified network service must offer its corresponding source to users interacting with it remotely. Third-party components retain their upstream licenses. [Project license](LICENSE) · [Third-party notices](THIRD_PARTY.md)

Use the operator tools for paginated Blob inspection, cluster discovery and fio workloads through the SDK. [Build and use the tools](tools/README.md)
