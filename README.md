# KyteStore

[![Full unit tests on main](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/royguo/kytestore2.0/actions/workflows/ci.yml?query=branch%3Amain+event%3Apush)

KyteStore is a general-purpose distributed BLOB storage system that can power your database, object store, and more.

New KyteStore releases are distributed as source. Download a tag's source archive from GitHub Releases or check out the tag with Git. The steps below build all three servers, the C and C++ SDKs and the operator tools, then run a single-replica Blob against a local cluster. [Releases](https://github.com/royguo/kytestore2.0/releases) · [Build from source](#build-from-source) · [Deploy a single-node cluster](#deploy-a-single-node-cluster)

## Blob API

A Blob is a named, append-only byte address space with a stable ID and up to **128 GiB** of retained data. Open it by ID after creation or name lookup. Multiple readers can share it with one exclusive writer. Configure the SDK with RootServer seed addresses. C11 and C++17 applications link the same `KyteStore::sdk` library. The tables describe `main`. Name management, deletion, Sync and truncation were added after v2.0.1.

### Handles and data

| C++17 API | C11 API | Guarantee |
|---|---|---|
| `Sdk::Initialize` | `kytestore_blob_client_init` | Initializes an empty SDK locally. The first catalog request discovers MetaServer. Share the SDK across handles and keep it alive until they are released. |
| `OpenBlob` | `kytestore_blob_open` | Opens an ID into an empty handle. A reader loads the published group map. Append mode acquires exclusive ownership. A competing writer can receive `Busy`. |
| `Append`, `AppendAsync` | `kytestore_blob_append` | Final success acknowledges the full payload and returns its absolute starting offset and length. EC_AW accepts whole stripes. Replica and EC_UAW accept unaligned writes. An `OutcomeUnknown` append may already be present. Replaying the payload can duplicate it. |
| `PRead`, `PReadAsync` | `kytestore_blob_pread` | Reads at an absolute offset. A reader refreshes its view once when a request extends past cached EOF. A read crossing published EOF returns the available prefix. Starting at EOF succeeds with zero bytes. Starting below the retained range or above published EOF returns `OutOfRange`. On failure the valid byte count is zero. |
| `BlobHandle::Sync` | `kytestore_blob_sync` | Waits for earlier admitted I/O on the writer, flushes the retained prefix and publishes its absolute durable end. The writer stays open. If the preceding Append has an unknown outcome, Sync cannot certify that boundary. |
| `BlobHandle::Close` | `kytestore_blob_close` | Drains accepted I/O and callbacks. On writer success, the final EOF is published and write ownership is released. Repeated Close after success returns OK. Use Sync before Close when a device-flush guarantee is required. |
| `BlobHandle` destructor | `kytestore_blob_handle_release` | Releases the local handle reference. Explicitly Close a writer to obtain a publication result. Open the same ID again into a fresh, empty handle. |
| `Sdk` destructor | `kytestore_blob_client_release` | Releases the local SDK reference. Finish outstanding callbacks and release handles first. |
| `GetMetricsText` | `kytestore_blob_metrics_text` | Returns this SDK instance's OpenMetrics snapshot. The C size includes the terminating NUL. |

After a successful writer Sync or Close, an already-open reader can read the newly published bytes on its next PRead across its old EOF. Append alone can become visible later, when the writer reports progress.

Append and PRead accept up to 64 MiB per call. In C, pass a zero-initialized completion to wait or supply a callback to submit asynchronously. In both languages a successful submission promises one final callback, which can run before submission returns. A rejected submission has no callback. Keep the SDK, handle, buffers, outputs and callback context alive through completion. Same-handle callbacks run in submission order. Do blocking application work outside the callback. [SDK contract and resource options](docs/publish/sdk.md)

### Names, metadata and space

| C++17 API | C11 API | Guarantee |
|---|---|---|
| `CreateBlob` | `kytestore_blob_create` | Exclusively creates an empty Blob and returns its ID. Names are byte-exact, 1–1024 bytes, with no embedded NUL. An occupied name returns `AlreadyExists`. |
| `LookupBlobId` | `kytestore_blob_lookup_id` | Resolves the name's current binding. Use the returned ID for subsequent operations. |
| `HardLinkBlob`, `RenameBlob` | `kytestore_blob_hard_link`, `kytestore_blob_rename` | A hard link adds a name for the same contents and writer. An occupied name returns `AlreadyExists`. Rename atomically moves the expected binding, rejects overwrite and succeeds when renaming a binding to itself. |
| `ListBlobNames` | `kytestore_blob_list_names` | Lists one Blob's current names in byte order, 1–256 per page. The last returned name is the exclusive cursor for the next page. Concurrent changes can affect later pages. |
| `UnlinkBlob`, `DeleteBlob` | `kytestore_blob_unlink`, `kytestore_blob_delete` | Unlink removes one binding. The last unlink retires the Blob. Delete requires exactly one remaining name and returns `Conflict` if others exist. Final removal confirms writer fencing. Physical reclamation runs in the background. |
| `StatBlob` | `kytestore_blob_stat` | Returns capacity, absolute published EOF (`used_size_bytes`), first valid offset, redundancy and link count. Retained bytes equal EOF minus the first valid offset. |
| `TruncateBlob` | `kytestore_blob_truncate` | Sets a shorter or equal EOF within the retained range. Shortening fences the writer. EC_AW requires a stripe boundary. |
| `FTruncateBlob` | `kytestore_blob_ftruncate` | Releases whole groups before the target group and its predecessor. Returns the actual retained start. Released bytes replenish logical capacity. EOF and future append offsets stay absolute. |
| `FormatBlobId`, `ParseBlobId` | `kytestore_blob_id_format`, `kytestore_blob_id_parse` | Convert between the ID and its canonical 32-digit lowercase hexadecimal form without contacting the cluster. |

After truncation or final removal, existing readers can retain an older view. Physical cleanup proceeds independently of the metadata change.

### C11 examples

Save the three C blocks below, in order, as `blob.c`. Both modes use a reader opened before the append. Each writes a message, calls Sync and reads the published bytes back through that reader.

**Synchronous Append, Sync and PRead**

```c
#include <kytestore/c/blob.h>

static const char message[] = "hello from C";
static const size_t length = sizeof(message) - 1;

static kytestore_blob_status_t transfer_sync(kytestore_blob_handle_t *writer, kytestore_blob_handle_t *reader,
                                             char *bytes, size_t *count) {
  const kytestore_blob_completion_t blocking = {0};
  kytestore_blob_append_result_t range;
  uint64_t durable_end;
  kytestore_blob_status_t s = kytestore_blob_append(writer, message, length, &range, blocking);
  if (!s.code) s = kytestore_blob_sync(writer, &durable_end);
  if (!s.code) s = kytestore_blob_pread(reader, range.offset, bytes, length, count, blocking);
  return s;
}
```

**Asynchronous Append and PRead**

The callback only records the final status and wakes the application thread. The example waits there because the read needs the offset assigned by the append. Each independently outstanding request needs its own completion and results.

```c
#include <errno.h>
#include <semaphore.h>
#include <stdlib.h>

struct completion {
  sem_t ready;                    // Signals that the callback has stored its result.
  kytestore_blob_status_t final;  // Final I/O status, read after the signal.
};

static void done(void *context, kytestore_blob_status_t final) {
  struct completion *op = context;
  op->final = final;
  sem_post(&op->ready);
}

static kytestore_blob_status_t wait_for(struct completion *op, kytestore_blob_status_t submitted) {
  if (submitted.code) return submitted;
  while (sem_wait(&op->ready) != 0) {
    if (errno != EINTR) abort();
  }
  return op->final;
}

static kytestore_blob_status_t transfer_async(kytestore_blob_handle_t *writer, kytestore_blob_handle_t *reader,
                                              char *bytes, size_t *count) {
  struct completion op;
  if (sem_init(&op.ready, 0, 0) != 0) return (kytestore_blob_status_t){KYTESTORE_IO_ERROR, 0};
  kytestore_blob_completion_t callback = {done, &op};
  kytestore_blob_append_result_t range;
  uint64_t durable_end;
  kytestore_blob_status_t s = wait_for(&op, kytestore_blob_append(writer, message, length, &range, callback));
  if (!s.code) s = kytestore_blob_sync(writer, &durable_end);
  if (!s.code) s = wait_for(&op, kytestore_blob_pread(reader, range.offset, bytes, length, count, callback));
  sem_destroy(&op.ready);
  return s;
}
```

<details>
<summary>C program setup, Create, Open and Close</summary>

```c
#include <stdio.h>
#include <string.h>

int main(int argc, char **argv) {
  if (argc != 4 || (strcmp(argv[3], "sync") && strcmp(argv[3], "async"))) {
    fprintf(stderr, "Usage: %s RS_HOST:PORT NEW_BLOB_NAME sync|async\n", argv[0]);
    return 2;
  }
  kytestore_blob_client_t *sdk = NULL;
  kytestore_blob_handle_t *writer = NULL, *reader = NULL;
  kytestore_blob_sdk_options_t config = {.rootserver_endpoints = {argv[1], strlen(argv[1])}};
  kytestore_blob_create_options_t spec = {.capacity_bytes = 1U << 20,
                                          .replica_type = KYTESTORE_REPLICA,
                                          .blob_name = {argv[2], strlen(argv[2])},
                                          .replica_count = 1};
  kytestore_blob_id_t id;
  char bytes[sizeof(message)];
  size_t count = 0;

  kytestore_blob_status_t s = kytestore_blob_client_init(config, &sdk);
  if (!s.code) s = kytestore_blob_create(sdk, spec, &id);
  if (!s.code) s = kytestore_blob_open(sdk, id, KYTESTORE_BLOB_APPEND, &writer);
  if (!s.code) s = kytestore_blob_open(sdk, id, KYTESTORE_BLOB_READ_ONLY, &reader);
  if (!s.code)
    s = strcmp(argv[3], "async") == 0 ? transfer_async(writer, reader, bytes, &count)
                                      : transfer_sync(writer, reader, bytes, &count);
  kytestore_blob_status_t w = kytestore_blob_close(writer);
  kytestore_blob_status_t r = kytestore_blob_close(reader);
  if (!s.code) s = w;
  if (!s.code) s = r;
  kytestore_blob_handle_release(reader);
  kytestore_blob_handle_release(writer);
  kytestore_blob_client_release(sdk);
  if (s.code) {
    fprintf(stderr, "SDK: %s (cause %s)\n", kytestore_status_label(s.code), kytestore_status_label(s.cause_code));
    return 1;
  }
  if (count != length || memcmp(bytes, message, count)) return 1;
  printf("%.*s\n", (int)count, bytes);
  return 0;
}
```

</details>

### C++17 examples

Save the three C++ blocks below, in order, as `blob.cc`. The C++ wrapper uses the same SDK and completion guarantees.

**Synchronous Append, Sync and PRead**

```cpp
#include <kytestore/sdk.h>

#include <string>
#include <string_view>

constexpr std::string_view message = "hello from C++";

kytestore::Status transfer_sync(kytestore::BlobHandle& writer, kytestore::BlobHandle& reader, std::string& bytes,
                                size_t& count) {
  kytestore::BlobAppendResult range{};
  uint64_t durable_end;
  auto s = writer.Append(message, range);
  if (s.ok()) s = writer.Sync(durable_end);
  if (s.ok()) s = reader.PRead(range.offset, bytes.data(), bytes.size(), count);
  return s;
}
```

**Asynchronous Append and PRead**

Each completion owns a promise. The application waits on the future only after the SDK accepts the request. The callback can also hand the result to the application's executor.

```cpp
#include <future>
#include <utility>

class Completion final : public kytestore::BlobCompletion {
 public:
  void Done(kytestore::Status final) noexcept override {
    auto signal = std::move(promise_);
    signal.set_value(std::move(final));
  }
  kytestore::Status Wait(kytestore::Status submitted) {
    if (!submitted.ok()) return submitted;
    return result_.get();
  }

 private:
  std::promise<kytestore::Status> promise_;
  std::future<kytestore::Status> result_ = promise_.get_future();
};

kytestore::Status transfer_async(kytestore::BlobHandle& writer, kytestore::BlobHandle& reader, std::string& bytes,
                                 size_t& count) {
  Completion append, read;
  kytestore::BlobAppendResult range{};
  uint64_t durable_end;
  auto s = append.Wait(writer.AppendAsync(message, range, append));
  if (s.ok()) s = writer.Sync(durable_end);
  if (s.ok()) s = read.Wait(reader.PReadAsync(range.offset, bytes.data(), bytes.size(), count, read));
  return s;
}
```

<details>
<summary>C++ program setup, Create, Open and Close</summary>

```cpp
#include <iostream>

int main(int argc, char **argv) {
  if (argc != 4 || (std::string_view(argv[3]) != "sync" && std::string_view(argv[3]) != "async")) {
    std::cerr << "Usage: blob_cpp RS_HOST:PORT NEW_BLOB_NAME sync|async\n";
    return 2;
  }
  kytestore::Sdk sdk;
  kytestore::BlobCreateOptions spec{1U << 20, kytestore::ReplicaType::Replica, argv[2]};
  spec.replica_count = 1;
  kytestore::BlobId id{};
  kytestore::BlobHandle writer, reader;
  std::string bytes(message.size(), '\0');
  size_t count = 0;

  auto s = sdk.Initialize({argv[1]});
  if (s.ok()) s = sdk.CreateBlob(spec, id);
  if (s.ok()) s = sdk.OpenBlob(id, kytestore::BlobOpenMode::Append, writer);
  if (s.ok()) s = sdk.OpenBlob(id, kytestore::BlobOpenMode::ReadOnly, reader);
  if (s.ok())
    s = std::string_view(argv[3]) == "async" ? transfer_async(writer, reader, bytes, count)
                                             : transfer_sync(writer, reader, bytes, count);
  auto w = writer.Close();
  auto r = reader.Close();
  if (s.ok()) s = std::move(w);
  if (s.ok()) s = std::move(r);
  if (!s.ok()) {
    std::cerr << kytestore_status_label(s.code) << " (cause " << kytestore_status_label(s.cause_code) << ")\n";
    return 1;
  }
  if (count != message.size() || bytes != message) return 1;
  std::cout << bytes << '\n';
}
```

</details>

### Build and run the examples

Save this `CMakeLists.txt` beside the two source files. Run against a cluster with RS, MS and at least one registered CS. Each command creates a single-replica Blob and needs a fresh name.

```cmake
cmake_minimum_required(VERSION 3.20)
project(blob_examples LANGUAGES C CXX)
find_package(KyteStoreClient 12 CONFIG REQUIRED)
find_package(Threads REQUIRED)
add_executable(blob_c blob.c)
target_compile_features(blob_c PRIVATE c_std_11)
target_link_libraries(blob_c PRIVATE KyteStore::sdk Threads::Threads)
add_executable(blob_cpp blob.cc)
target_compile_features(blob_cpp PRIVATE cxx_std_17)
target_link_libraries(blob_cpp PRIVATE KyteStore::sdk Threads::Threads)
```

```sh
cmake -S . -B build -DCMAKE_PREFIX_PATH="$KYTESTORE_PREFIX"
cmake --build build
./build/blob_c "$KYTE_RS_ENDPOINT" examples/c-sync-001 sync
./build/blob_c "$KYTE_RS_ENDPOINT" examples/c-async-001 async
./build/blob_cpp "$KYTE_RS_ENDPOINT" examples/cpp-sync-001 sync
./build/blob_cpp "$KYTE_RS_ENDPOINT" examples/cpp-async-001 async
```

### If a client exits without closing

On an orderly shutdown, stop submitting requests and check the writer's Close result before releasing local handles. If the application needs a durable boundary, call Sync first and record its returned end. An unknown Close outcome can be retried on the same handle. If it remains uncertain, reconcile the published data before resending an append.

A killed process loses its buffers, sockets and pending callbacks. Readers hold no write lease. When a writer disappears, its lease stops renewing (default 60 seconds from the last renewal, set by MetaServer's `--session-lease-ms`). After expiry MetaServer freezes the old active group and adopts the prefix supported by the available ChunkServers. An in-flight append can contribute bytes even if the application never saw a callback. Readers can continue to read the previously published prefix while MetaServer collects evidence. A successor can append at the adopted EOF once ownership is resolved. Insufficient evidence delays takeover. The Blob and its names survive the client's exit. [Writer recovery and quorum rules](docs/publish/metaserver.md#closing-an-expired-writer)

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

## Build from source

Run these commands from the top of an extracted source archive or a Git checkout on **Ubuntu 24.04 x86-64**. This is the production configuration used by CI, with Clang 16, libc++, MySQL support and SPDK AIO.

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

Provide a writable MySQL 8.4/InnoDB database and a user that can apply the RS and MS schemas. Set `KYTE_MYSQL_PASSWORD` in the environment of the control-plane processes. The commands below share one shell and use loopback addresses. [MySQL settings](docs/publish/metastore.md)

```sh
export PATH="$KYTESTORE_PREFIX/bin:$PATH"
export KYTE_MYSQL_HOST=127.0.0.1 KYTE_MYSQL_PORT=3306
export KYTE_MYSQL_DATABASE=kytestore KYTE_MYSQL_USER=kyte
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

When CS logs `registered node=` and MS logs `MetaServer bound namespace_id=`, check the disk with `chunk_tools status --admin 127.0.0.1:19001`. Run the C or C++ Blob example above with the exported `KYTESTORE_PREFIX` and `KYTE_RS_ENDPOINT`. Each writes a message, syncs the writer and prints the bytes read by an already-open reader. [Blob API and examples](#blob-api)

On subsequent starts, use the same three disk and node paths and run `kytestore_chunkserver 19000 --rootserver-endpoints="$KYTE_RS_ENDPOINT" --admin-port=19001`. Reserve `--format-spdk` for first initialization. On multiple hosts, use reachable service addresses, one CS per disk and one shared node configuration directory per host. [RootServer deployment](docs/publish/rootserver.md) · [MetaServer deployment](docs/publish/metaserver.md) · [ChunkServer disk settings](docs/publish/build.md#chunkserver-storage-target)

## Contributing

Contributions are welcome. A reproducible storage failure, a workload that exercises a difficult access pattern, or a documentation fix are all good ways to begin. Open an issue to discuss a design, or send a focused pull request with the tests that exercise it. [Contribution guide](CONTRIBUTING.md) · [Open issues](https://github.com/royguo/kytestore2.0/issues)

## License

KyteStore is licensed under the GNU Affero General Public License, version 3 only (`AGPL-3.0-only`). Commercial use and hosting are permitted under its terms. Section 13 explains how a modified network service must offer its corresponding source to users interacting with it remotely. Third-party components retain their upstream licenses. [Project license](LICENSE) · [Third-party notices](THIRD_PARTY.md)
