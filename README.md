# KyteStore 2.0

The standalone ChunkServer serves Photon TCP requests and stores each Chunk in a spdk blob on an AIO image or a PCIe NVMe namespace.
A lifecycle journal and periodic Chunk metadata checkpoints rebuild the directory at
startup. Append acknowledges data I/O completion. Seal flushes the data and footer
before publishing the lifecycle transition. See [lifecycle and recovery](docs/discussion/lifecycle-recovery.md).

The [documentation index](docs/README.md) covers the current implementation and dated benchmarks. See the [contribution guide](CONTRIBUTING.md) for development and commit conventions and the [migration record](docs/discussion/repository-migration.md) for project provenance.

## License

KyteStore is licensed under the GNU Affero General Public License, version 3 only (`AGPL-3.0-only`). Commercial use and hosting are permitted under its terms. Section 13 explains how a modified network service must offer its corresponding source to users interacting with it remotely. Third-party components retain their upstream licenses. [Project license](LICENSE) · [Third-party notices](THIRD_PARTY.md)

## Using the SDK

| API | Address space | Availability |
|---|---|---|
| `kytestore::Sdk::Chunks()` or a standalone `kytestore::ChunkSdk` | One Chunk on a specified ChunkServer. The caller supplies the logical Chunk ID and append offset. | Implemented over `libkytestore_client.so`. |
| `kytestore::BlobSdk` and `kytestore::Blob` | One distributed object composed of Chunks. `CreateBlob` takes a replication mode (`Replica1`, `Replica3`, or `Ec6_3`). `Blob::Append(data)` returns a Blob offset and a confirmed byte count. | Interface only. A concrete Blob service and factory are pending. |

### Build a Chunk SDK application

From the repository root, install the Client package from a Photon-enabled build. The SDK exposes C++17 headers and the shared Client library. [Build and installation](docs/publish/build.md)

```sh
export KYTESTORE_PREFIX="$PWD/sdk-install"
cmake --build build-client --target kytestore_client
cmake --install build-client --prefix "$KYTESTORE_PREFIX"
```

In your application's `CMakeLists.txt`, link the installed target. C applications can link `KyteStore::client` and include `<kytestore/c/client.h>`.

```cmake
cmake_minimum_required(VERSION 3.20)
project(chunk_example LANGUAGES CXX)
find_package(KyteStoreClient 7 CONFIG REQUIRED)
add_executable(chunk_example example.cc)
target_link_libraries(chunk_example PRIVATE KyteStore::sdk_cpp)
```

Save the following as `example.cc`. It creates Chunk 42 on one disk, appends five bytes at offset zero, seals the confirmed prefix and reads it back.

```cpp
#include <kytestore/sdk.h>
#include <cstdint>
#include <iostream>
#include <string>
#include <string_view>

int report(const kytestore::Status& status) {
  std::cerr << "SDK error " << status.code << ": " << status.message << '\n';
  return 1;
}

int main() {
  kytestore::Sdk sdk;
  auto& chunks = sdk.Chunks();
  kytestore::ChunkSdkOptions connection;
  connection.host = "127.0.0.1";
  connection.port = 19000;
  if (auto status = chunks.Open(connection); !status.ok()) return report(status);

  constexpr std::uint64_t id = 42;
  constexpr std::string_view payload = "hello";
  kytestore::ChunkCreateOptions create;
  create.capacity = 128ULL << 20;
  create.preallocate = false;
  if (auto status = chunks.CreateChunk(id, create); !status.ok()) return report(status);

  kytestore::ChunkInfo replica;
  if (auto status = chunks.GetChunkInfo(id, replica); !status.ok()) return report(status);
  auto append = chunks.AppendChunk(id, replica.unique_id, 0, payload);
  if (!append.ok()) return report(append);

  kytestore::ChunkSealOptions seal;
  seal.final_size = append.info.assigned_offset + payload.size();
  seal.revision = 1;
  seal.seal_time = 1;  // Example timestamp chosen once for this seal decision.
  seal.unique_id = append.info.unique_id;
  if (auto status = chunks.SealChunk(id, seal); !status.ok()) return report(status);

  std::string data;
  if (auto status = chunks.ReadChunk(id, 0, payload.size(), data); !status.ok()) return report(status);
  std::cout << data << '\n';
  return data == payload ? 0 : 1;
}
```

In a second terminal, start the SPDK-enabled server with a fresh AIO image. Set `TMPDIR` to a writable directory on a filesystem that supports direct I/O. The example initializes the image on its first start. Omit `--format-spdk` on subsequent starts.

```sh
demo=$(mktemp -d "${TMPDIR:-/tmp}/kyte-demo.XXXXXX")
truncate -s 256M "$demo/device.img"
./build-spdk/kytestore_chunkserver "$demo/device.img" 19000 --format-spdk --node-config-dir="$demo/node" --admin-port=0
```

In the terminal where you exported `KYTESTORE_PREFIX`, change to the application directory and run the example. It prints `hello`. Running it again against the same disk returns `KYTESTORE_ALREADY_EXISTS` at Create.

```sh
cmake -S . -B build -DCMAKE_PREFIX_PATH="$KYTESTORE_PREFIX"
cmake --build build
./build/chunk_example
```

### Trace one request

Wrap one synchronous SDK call in a trace scope. This C++17 example asks the serving disk to print its stage timings for that call.

```cpp
std::string data;
{
  kytestore_trace_options_t options{};
  options.trace_id = 78142;
  options.force_log = 1;
  kytestore::RpcTraceScope trace(options);
  auto status = chunks.ReadChunk(id, 0, 4096, data);
  if (!status.ok()) return report(status);
}
```

For slow requests only, leave `force_log` at zero and set `max_timeout_ms` to the reporting threshold. The log includes the trace ID, node, disk, local Chunk instance, operation and elapsed microseconds. The scope also works for Append and lifecycle calls. [Trace fields and timing boundaries](docs/publish/sdk.md#slow-rpc-traces)

### Offsets, receipts and retries

| Operation | How to use the result |
|---|---|
| `AppendChunk(id, unique_id, expect_offset, data)` | Supply the cached local instance UID and expected EOF in user bytes. A stale UID returns `Conflict`. On success, `info.assigned_offset` is the start of this call. On `KYTESTORE_OFFSET_MISMATCH` the server rejected the write. A confirmed mismatch receipt carries `observed_eof`, `node_id`, `disk_id` and the local `unique_id`. On `KYTESTORE_OUTCOME_UNKNOWN`, reconcile the attempted range before retrying. |
| `ChunkAppendTask(id, unique_id, starting_offset)` | `Write()` advances the cursor on success. An offset mismatch, identity conflict or unknown outcome sets `NeedsDecision()`. Use `ResumeAt(confirmed_offset)` for the same UID. After an instance change, refresh the replica mapping and create a new task if the pending bytes still belong on that replica. |
| `GetChunkInfo`, `ReadChunk`, `ReadChunkInto` | GetChunkInfo reports the replica's size, readable end, health and UID. Both reads take a logical Chunk ID and byte range and read the current instance on the bound disk, including after recreation. Use a caller-owned buffer only when `ReadChunkInto` succeeds. |
| `SealChunk(id, seal)` | Supply the decided final size, a positive revision, the seal timestamp and this replica's `unique_id`. Reuse the same fields on retry. A short replica records the missing suffix for repair. |
| `MarkChunkReadOnly(receipt)` | Requests read-only status for the replica identified by a confirmed mismatch receipt. |
| `TrimChunk(id, unique_id, offset, length)`, `DeleteChunk(id, unique_id)` | Trim discards whole interior data pages of a sealed Chunk. Delete acknowledges the durable logical deletion. The maintainer reclaims the physical space. Save the local `unique_id` from GetChunkInfo when deciding to trim or delete. Use that same ID on every retry so a repaired or recreated replica is protected. |

Append completion reports local direct I/O completion. Seal flushes the data and footer before publishing the sealed state. Each new connection verifies its target before issuing a Chunk operation. When placement supplies a node and disk, set `ChunkSdkOptions::target` to that pair. Set `resolve_target` to look up its current IPv4 endpoint after a failure. A session opened with only a host and port discovers the disk on first contact and pins it for the lifetime of that handle. [SDK reference](docs/publish/sdk.md#target-binding-and-reconnection) · [Chunk SDK options](include/kytestore/chunk_options.h)

The SDK and ChunkServer must use the same RPC protocol version. Wire v15 requires a `BindTarget` handshake
and whole-frame CRC32C in both directions. Append/Read
use a 16 MiB warning threshold and a 64 MiB hard limit. See the
[API contract](docs/discussion/single-node-api.md) and [sparse logging](docs/discussion/logging.md).
The library manages its own Photon owner and accepts calls from ordinary threads.
Bounded channels run different Chunks concurrently and can aggregate queued appends
to contiguous offsets on one Chunk.

## ChunkServer storage path

The SDK connects over TCP. On the disk owner's thread, Photon serves the RPC and the ChunkServer submits data through ChunkFS, spdk blobstore and the selected SPDK block device. An image path selects Linux AIO with direct I/O. A PCI address such as `nvme://0000:81:00.0/2` selects namespace 2 on a PCIe NVMe controller. Both use the same page layout, DMA buffers, completion path and recovery. The production RPC event engine is epoll. [Build and disk configuration](docs/publish/build.md#chunkserver-storage-target)

## Phase 1 module foundation

This branch starts an independent C++20 storage implementation. Phase 1 establishes
source layout, independently linked modules, configuration validation and lifecycle
contracts. It does **not** implement a functioning distributed storage service.

## Default build targets

| Target | Responsibility reserved for later implementation | Phase 1 implementation |
|---|---|---|
| kyte_rootserver | FoundationDB-backed topology and membership | Config/state lifecycle |
| kyte_metaserver | FoundationDB-backed Chunk metadata/coordination | Config/state lifecycle |
| kyte_chunkserver | Single-disk-per-process Chunk engine | Disk config/state lifecycle |
| kyte_common | Small shared status/config/lifecycle definitions | Implemented |

The three Phase 1 service modules share kyte_common.
These Phase 1 lifecycle skeletons are separate from the opt-in Client library and
standalone ChunkServer targets described above.
No S3/FS target, transport, executor, coroutine library, disk IO backend or EC codec
is selected by the default build. Linking a module does not imply opening FDB,
starting a listener, accessing disks, spawning workers or admitting user IO.

## Lifecycle

`Created -> Initialize(valid config) -> Initialized -> Start -> Running`

`Stop` moves initialized/running modules to Stopped. It is idempotent. `Close` is
idempotent from every state and is called by destructors. Closed/stopped instances
cannot restart; create a new instance. Invalid initialization leaves Created so a
corrected configuration can be retried. All errors have a typed Status code and a
message. Calls must currently be serialized by the owner; phase 2 defines threading.

Initialize checks configuration syntax, not filesystem permissions, hardware,
FoundationDB reachability or failure-domain placement. Disk paths are normalized
lexically, not resolved through symlinks. Runtime resource validation belongs to
future implementations before Running may mean actual service readiness.

## Build / tests

Fresh native builds default to Clang and libc++. Install Clang, libc++ and
libc++abi development files (tested with LLVM 16). To select GCC and libstdc++,
configure a fresh build directory with `CC=gcc CXX=g++`. Build Photon,
protobuf and Snappy with the server's C++ standard library.
[Toolchain and dependency setup](docs/publish/build.md)

Executable targets default to jemalloc and require its development library.
Use `-DKYTE_PROCESS_ALLOCATOR=system` to keep the system allocator. The installed
Client shared library does not force an application's allocator choice.
The standalone server also enforces a shared heap/Photon-stack/external-reservation
[memory budget](docs/discussion/memory-budget.md) with a shared AIO/NVMe configuration model, CLI-over-environment precedence,
startup memory/FD checks, CPU/helper placement and a read-only `--check-config`.
See [configuration](docs/discussion/server-configuration.md) and [code organization](docs/discussion/code-organization.md).
The RPC Append/Read paths [share bounded DMA page buffers](docs/discussion/dma-zero-copy.md)
with ChunkFS, using payload views for scatter receive/send without flattening data.
ChunkServer emits [periodic metric summaries](docs/discussion/chunkserver-metrics.md) every 30 seconds
(configurable online), exports local OpenMetrics and optionally sends standard Prometheus
Remote Write. Photon server builds additionally require Protobuf/compiler, Snappy and
libcurl >= 7.85; these dependencies do not enter the installed Client library.
The [single-node hardening plan](docs/discussion/single-node-hardening-plan.md)
tracks recovery, journal rotation, configuration and remaining production work.

```sh
cmake -S . -B build-v2 -DBUILD_TESTING=ON
cmake --build build-v2
ctest --test-dir build-v2 --output-on-failure
# Convenience wrapper for the same unified CMake/CTest suite:
./scripts/test.sh
```

C++20, CMake and Python 3 are required for tests. All correctness cases share `kytestore_ut`, with child
process isolation for Photon/SPDK. Performance, chaos and temporary experiments
have separate runners. See [test layout, commands and the 90% line coverage gate](tests/README.md).

## Preserved experiments

Earlier local storage/EC experiments have been moved without deletion to
`experiments/local-prototype/`. They are **not part of the normal target graph**,
are not production components and do not establish phase-2 RPC/IO choices. Their
README and test script describe their narrower verification and outstanding risks.
The design direction is captured in [phase plan](docs/discussion/phase-plan.md).

## SPDK implementation and verification

See [Photon/SPDK ChunkFS](docs/discussion/phase2-spdk.md) for the AIO and NVMe data paths, bounded DMA buffers, batched IO and shared lifecycle recovery.
Performance and integration validation primarily use [SPDK AIO on /data00](tests/benchmarks/results/2026-11-18-aio/README.md).
The unified benchmark driver defaults to AIO for SPDK builds and requires an explicit storage directory.
Malloc remains a fast UT/CPU-experiment backend. The current guest exposes virtio disks; NVMe controller
passthrough remains unverified. See [Chunk model](docs/discussion/chunk-model.md) for terminology,
[recovery](docs/discussion/lifecycle-recovery.md) for best-effort restart semantics, and
[memory/performance](docs/benchmarks/2026-11-17/single-node-performance.md) for measured limits.
