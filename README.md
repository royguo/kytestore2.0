# KyteStore

[![Full unit tests on main](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)

KyteStore is a general-purpose distributed BLOB storage system that can power your database, object store, and more.

The first release of the KyteStore 2.0 architecture provides a basic Blob read/write demo. The Linux x86-64 bundle includes the three servers, the C and C++ SDKs and operator tools. Supply a MySQL instance for metadata. [Download v2.0.1](https://github.com/royguo/kytestore2.0/releases/tag/v2.0.1) · [Installation](docs/publish/build.md#relocatable-linux-bundle)

## Blob API

A Blob is a named, append-only byte address space with a stable ID and capacity of up to **128 GiB**. Initialize one SDK with RootServer seed addresses and share it across handles. C applications include `<kytestore/c/blob.h>`. The header-only C++17 wrapper in `<kytestore/sdk.h>` uses the same C ABI. Both link `KyteStore::sdk`. Name management and deletion are available in builds from `main` after v2.0.1.

| Operation | C API | C++17 API |
|---|---|---|
| Initialize and release an SDK | `kytestore_blob_client_init`, `kytestore_blob_client_release` | `Sdk::Initialize`, RAII |
| Create a named Blob or resolve a name to its ID | `kytestore_blob_create`, `kytestore_blob_lookup_id` | `CreateBlob`, `LookupBlobId` |
| List the names of one Blob, one page at a time | `kytestore_blob_list_names` | `ListBlobNames` |
| Add or rename a binding to the same ID | `kytestore_blob_hard_link`, `kytestore_blob_rename` | `HardLinkBlob`, `RenameBlob` |
| Remove one binding or delete a singly named Blob | `kytestore_blob_unlink`, `kytestore_blob_delete` | `UnlinkBlob`, `DeleteBlob` |
| Convert a Blob ID to or from its 32-digit text form | `kytestore_blob_id_format`, `kytestore_blob_id_parse` | `FormatBlobId`, `ParseBlobId` |
| Open a read handle or the exclusive append handle | `kytestore_blob_open` | `OpenBlob` |
| Append and obtain the assigned offset and length | `kytestore_blob_append` | `Append`, `AppendAsync` |
| Read at an absolute offset and obtain the actual byte count | `kytestore_blob_pread` | `PRead`, `PReadAsync` |
| Inspect capacity, visible EOF, redundancy and link count | `kytestore_blob_stat` | `StatBlob` |
| Close a handle and release it | `kytestore_blob_close`, `kytestore_blob_handle_release` | `BlobHandle::Close`, RAII |
| Read the SDK's OpenMetrics snapshot | `kytestore_blob_metrics_text` | `GetMetricsText` |

A successful writer Close publishes its final EOF. Another writer can reopen the same ID. Pass a zero-initialized C completion for synchronous I/O. With a callback, a successful submission delivers one final status. Keep the buffer, result and callback context alive until completion. An Append returning `OutcomeUnknown` may already have written data. Replaying it can duplicate bytes. [SDK contract and resource options](docs/publish/sdk.md)

The examples each create a single-replica Blob, append a message, close the writer and read the message back. Run them against a cluster with RS, MS and at least one registered CS. Supply a fresh Blob name on each run. Creation of an existing name returns `AlreadyExists`.

### C11

Save as `blob.c`.

```c
#include <kytestore/c/blob.h>
#include <stdio.h>
#include <string.h>

int main(int argc, char **argv) {
    if (argc != 3) { fprintf(stderr, "Usage: %s RS_HOST:PORT NEW_BLOB_NAME\n", argv[0]); return 2; }
    kytestore_blob_client_t *sdk = NULL;
    kytestore_blob_handle_t *writer = NULL, *reader = NULL;
    kytestore_blob_sdk_options_t config = {.rootserver_endpoints = {argv[1], strlen(argv[1])}};
    kytestore_blob_create_options_t spec = {
        .capacity_bytes = 1U << 20, .replica_type = KYTESTORE_REPLICA,
        .blob_name = {argv[2], strlen(argv[2])}, .replica_count = 1
    };
    kytestore_blob_id_t id = {0};
    kytestore_blob_append_result_t appended = {0};
    const kytestore_blob_completion_t sync = {0};
    const char message[] = "hello from C";
    char bytes[sizeof(message) - 1];
    size_t count = 0;

    kytestore_blob_status_t s = kytestore_blob_client_init(config, &sdk);
    if (!s.code) s = kytestore_blob_create(sdk, spec, &id);
    if (!s.code) s = kytestore_blob_open(sdk, id, KYTESTORE_BLOB_APPEND, &writer);
    if (!s.code) s = kytestore_blob_append(writer, message, sizeof(bytes), &appended, sync);
    if (!s.code) s = kytestore_blob_close(writer);
    if (!s.code) s = kytestore_blob_open(sdk, id, KYTESTORE_BLOB_READ_ONLY, &reader);
    if (!s.code) s = kytestore_blob_pread(reader, appended.offset, bytes, sizeof(bytes), &count, sync);
    if (!s.code) s = kytestore_blob_close(reader);
    int matched = !s.code && count == sizeof(bytes) && !memcmp(bytes, message, count);
    if (s.code) fprintf(stderr, "SDK: %s (cause %s)\n", kytestore_status_label(s.code),
                        kytestore_status_label(s.cause_code));
    if (matched) printf("%.*s\n", (int)count, bytes);
    kytestore_blob_handle_release(reader);
    kytestore_blob_handle_release(writer);
    kytestore_blob_client_release(sdk);
    return matched ? 0 : 1;
}
```

### C++17

Save as `blob.cc`. The read uses asynchronous completion.

```cpp
#include <kytestore/sdk.h>
#include <future>
#include <iostream>
#include <string>
#include <utility>

class ReadDone final : public kytestore::BlobCompletion {
public:
    std::promise<kytestore::Status> result;
    void Done(kytestore::Status status) noexcept override { result.set_value(std::move(status)); }
};

int main(int argc, char **argv) {
    if (argc != 3) { std::cerr << "Usage: blob_cpp RS_HOST:PORT NEW_BLOB_NAME\n"; return 2; }
    kytestore::Sdk sdk;
    kytestore::SdkOptions config{argv[1]};
    config.io_threads = 2;
    config.max_inflight_rpcs = 64;
    config.max_memory_bytes = 512ULL << 20;
    kytestore::BlobCreateOptions spec{1U << 20, kytestore::ReplicaType::Replica, argv[2], {}, 1};
    kytestore::BlobId id{};
    kytestore::BlobHandle writer, reader;
    kytestore::BlobAppendResult appended{};
    const std::string message = "hello from C++";
    std::string bytes(message.size(), '\0');
    size_t count = 0;
    ReadDone done;
    auto final = done.result.get_future();

    auto s = sdk.Initialize(config);
    if (s.ok()) s = sdk.CreateBlob(spec, id);
    if (s.ok()) s = sdk.OpenBlob(id, kytestore::BlobOpenMode::Append, writer);
    if (s.ok()) s = writer.Append(message, appended);
    if (s.ok()) s = writer.Close();
    if (s.ok()) s = sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader);
    if (s.ok()) s = reader.PReadAsync(appended.offset, bytes.data(), bytes.size(), count, done);
    if (s.ok()) s = final.get();
    if (s.ok()) s = reader.Close();
    if (!s.ok()) {
        std::cerr << kytestore_status_label(s.code) << " (cause " << kytestore_status_label(s.cause_code) << ")\n";
        return 1;
    }
    if (count != message.size() || bytes != message) return 1;
    std::cout << bytes << '\n';
}
```

Build both programs with the installed SDK package. Save this as `CMakeLists.txt` beside the two source files.

```cmake
cmake_minimum_required(VERSION 3.20)
project(blob_examples LANGUAGES C CXX)
find_package(KyteStoreClient 11 CONFIG REQUIRED)
add_executable(blob_c blob.c)
target_compile_features(blob_c PRIVATE c_std_11)
target_link_libraries(blob_c PRIVATE KyteStore::sdk)
add_executable(blob_cpp blob.cc)
target_compile_features(blob_cpp PRIVATE cxx_std_17)
target_link_libraries(blob_cpp PRIVATE KyteStore::sdk)
```

```sh
cmake -S . -B build -DCMAKE_PREFIX_PATH="$KYTESTORE_PREFIX"
cmake --build build
./build/blob_c "$KYTE_RS_ENDPOINT" examples/c-001
./build/blob_cpp "$KYTE_RS_ENDPOINT" examples/cpp-001
```

## Architecture

```text
Application
    |
    v
 Blob SDK ---- discover services and disks ----> RootServer ----+
    |                                                           |
    +------ names, maps, writer leases --------> MetaServer ----+--> Metastore --> MySQL
    |                                                           (transactional metadata)
    |
    +------ Append / PRead ------> ChunkServer on each selected disk
                                       |
                                    ChunkFS
                                       |
                                    SPDK blobstore
                                       |
                                    AIO disk image
```

The SDK learns the MetaServer endpoints from RootServer. MetaServer assigns groups, records published ranges and recovers an expired writer from its frozen ChunkServers. The SDK uses those routes to send payloads directly to the owning ChunkServers. Each ChunkServer registers its disk with RootServer and reports its session to MetaServer. [RootServer](docs/publish/rootserver.md) · [MetaServer](docs/publish/metaserver.md)

A physical Chunk defaults to 64 MiB of user data. A replicated group can hold 64 MiB of Blob data. An EC group with D data units can hold up to D times that amount, rounded to complete stripes and capped by the remaining Blob capacity. UAW redo space can cause earlier rotation. The SDK supports Blob capacities up to 128 GiB. [Chunk layout and disk sizing](docs/publish/chunk-layout.md)

## Core technologies

| Component | How KyteStore uses it |
|---|---|
| Run-to-completion (RTC) | Photon coroutines keep a foreground ChunkServer request on its owning execution thread through RPC, ChunkFS and storage completion. |
| Zero-copy and direct I/O | Eligible reads and writes reuse DMA buffers across ChunkFS and the transport. Framing, partial pages and EC encoding can still require copies. |
| SPDK | Each ChunkServer manages its disk with SPDK blobstore. The default backend uses direct AIO against the configured disk image. ChunkFS checks data-page CRCs and recovers local metadata after a restart. |
| Replication and erasure coding | A replicated Blob accepts 1–64 copies on distinct nodes (default 3). Set `BlobCreateOptions::replica_count` at creation. For aligned EC (AW) and unaligned EC (UAW), configure the data count, parity count and logical stripe size. Both EC modes share a systematic Reed–Solomon codec. UAW additionally protects the active partial stripe with redo. |
| SDK resource control | Each SDK shares a configurable pool of network threads across its disk connections (default 2), caps concurrent CS RPCs (default 64), and budgets managed memory (default 512 MiB). Ready adjacent asynchronous requests on a handle can share I/O. A large PRead overlaps known Chunk Groups on the existing unit workers. |
| Degraded reads | Each SDK reuses healthy disk connections across its handles. Independent SDK instances rank equivalent replicas with independent seeds. A healthy EC read goes directly to its data column. Under failure the SDK tries another copy or reconstructs from the first sufficient set of verified rows under the original deadline. A reconstructed UAW tail must match its published digest. Spare equations allow the reader to try other combinations within the request deadline. |
| Independent metastore | Operators supply MySQL for the RS and MS transactional metadata. The metastore module handles backend access and schema management. Chunk payloads live on the ChunkServers. |

See the [Chunk layout](docs/publish/chunk-layout.md), [replica repair](docs/publish/replica-repair.md) and [metastore guide](docs/publish/metastore.md) for the on-disk and control-plane contracts.

## Benchmarks

## Build and test

The default native build uses C++20, Clang and libc++. From the repository root, run the following commands for the default modules and their tests. The build guide covers the dependencies and additional options for a standalone SPDK-enabled ChunkServer. [Build instructions](docs/publish/build.md)

```sh
cmake -S . -B build -DBUILD_TESTING=ON
cmake --build build
ctest --test-dir build --output-on-failure
```

Find module contracts and design discussions in the [documentation index](docs/README.md). For test runners, benchmarks and contribution conventions, see the [test guide](tests/README.md) and [contribution guide](CONTRIBUTING.md).

Run `./build.sh` to package RootServer, MetaServer, ChunkServer, the SDK and operator tools in `output/`. Use `chunk_tools` for live replica diagnostics, manual repair and offline metadata inspection. [Release bundle](docs/publish/build.md#relocatable-linux-bundle) · [Operator guide](docs/publish/chunk-tools.md)

## Contributing

Contributions are welcome. A reproducible storage failure, a workload that exercises a difficult access pattern, or a documentation fix are all good ways to begin. Open an issue to discuss a design, or send a focused pull request with the tests that exercise it. [Contribution guide](CONTRIBUTING.md) · [Open issues](https://github.com/royguo/kytestore2.0/issues)

## License

KyteStore is licensed under the GNU Affero General Public License, version 3 only (`AGPL-3.0-only`). Commercial use and hosting are permitted under its terms. Section 13 explains how a modified network service must offer its corresponding source to users interacting with it remotely. Third-party components retain their upstream licenses. [Project license](LICENSE) · [Third-party notices](THIRD_PARTY.md)
