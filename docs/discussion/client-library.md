# SDK and Client Library

This document retains the interface specifications and packaging design used during the development phase of the standalone Chunk Client. The current interface for external access is through the Blob interface provided by `kytestore::Sdk`. The standalone tool explicitly uses the internal Chunk Client framework. Details regarding the installation targets, errors, and callback mechanisms can be found in the [Public SDK Documentation](../publish/sdk.md) documentation.

| Caller | Target object and address | Create parameters | Append and return value |
|---|---|---|---|
| Single-node Tools, Tests, and Upper-Level Storage Clients | `ChunkSdk` connects to a host/port to perform operations with the local `chunk_id` | Use default disk settings, or specify capacity (user bytes) and whether to pre-allocate | `AppendChunk(id, unique_id, expect_offset, data)` verifies the logical EOF of the Chunk. The reply provides the local write start point, EOF, node, disk, and instance. |
| Terminal Applications | `Sdk` creates a logical Blob. The BlobId can be obtained by name, and then `OpenBlob` is called to obtain the `BlobHandle`. A Blob is composed of Chunks arranged in a specific order. | `BlobCreateOptions` must specify the name and positive capacity. The `ReplicaType` defaults to three replicas, and the redundancy mode is determined during creation. | `BlobHandle::Append` returns the logical starting point and the number of confirmed bytes within the Blob. `PRead` uses the same address space. Both methods are asynchronous. |
| Replica Placement and Repair | Internal Clients create selected replicas or EC shards on specified disks | `ChunkCreateProfile` contains physical role, shard number, and geometric parameters. The CS writes these tags to the local header. | Multi-replica confirmation strategies are handled at the upper level. Single-node writes only compare local EOF. |

The Blob SDK has implemented local initialization and ID conversion. Persistent mapping, reopening, and takeover of writes are handled by the distributed control layer. In the document, "spdk blob" refers to the physical object that stores a local Chunk instance. Terminal Blobs can span multiple Chunks and disks.[Chunk Interface](../../include/kytestore/chunk_sdk.h) · [Blob Contract](../../include/kytestore/blob_sdk.h)

## Modules and naming

```mermaid
flowchart LR
  S["Internal ChunkSdk"] --> C["Client C ABI"]
  J["future Java SDK / JNI"] -.-> C
  C --> R["ClientCore"]
  R --> P["ChunkServerClient"]
  I["InternalChunkClient"] --> P
  P -->|TCP v11 + frame CRC32C| V["PhotonChunkServer"]
  V --> A["AdmissionController / LocalChunkStore"]
  A --> F["PhotonFileChunkFS / native AIO"]
  A --> B["PhotonSpdkChunkFS / Blobstore / bdev"]
```

`Client C ABI → ClientCore → ChunkServerClient` has been incorporated into `libkytestore_client.so`. The shared library does not include ChunkServer, LocalChunkStore, file backend, journal, `chunk_meta_checkpoint`, or access control implementations. When the internal service already has a Photon owner, `ChunkServerClient` can be directly reused without going through the language SDK.

| Layer | Name and file | CMake target / artifact |
|---|---|---|
| Public C++ SDK | `Sdk`, `BlobHandle`, `Status`.[sdk.h](../../include/kytestore/sdk.h) | `KyteStore::sdk_cpp`, `libkytestore_sdk.so.7` |
| Stable C Boundaries | `kytestore_client_t`, `kytestore_client_*`, `kytestore_chunk_*`. [client.h](../../include/kytestore/c/client.h) | `kytestore_client` / `KyteStore::client`, `libkytestore_client.so` |
| Client Runtime | `kytestore::client::ClientCore`. [client_core.h](../../include/kytestore/client/client_core.h) | `kytestore_client_core`, internal static library |
| ChunkServer RPC Proxy | `kytestore::client::ChunkServerClient`. [chunkserver_client.h](../../include/kytestore/client/chunkserver_client.h) | `kytestore_chunkserver_client`, internal static library |
| Server-side Running Modules | RPC handler, file backend, journal, recovery, `chunk_meta_checkpoint`, management interface, and runner | `kytestore_chunkserver_runtime`, internal static library |
| Server Programs | [chunkserver.cc](../../tools/chunkserver.cc) | `kytestore_chunkserver` |

Future Blob implementations will include organization location parsing, cross-chunk mapping, and confirmation strategies. The ClientCore of a Chunk will only access the designated ChunkServer. For Java interfaces, it is recommended to use `KyteStoreSdk`. JNI calls will utilize the C ABI here. The routing logic for Java bindings, RootServer/MetaServer, has not yet been implemented.

The original `PhotonChunkClient` remains a compatible alias for the source code of `ChunkServerClient`. `InternalChunkClient` now uses the new proxy directly. The old `kyte_photon` has been changed to target the INTERFACE combination for testing/demo purposes. The official client and independent server will each link to their own implementations.

## Runtime and interface contract

The current version provides a bounded RPC connection pool, cross-chunk parallelism, chunk-level write aggregation, detailed error codes, and GetChunkInfo. A handle maintains a private OS/Photon owner. Ordinary user threads do not need to interact with Photon.

| User interface | Client C ABI | Semantics |
|---|---|---|
| `CreateChunk` | `kytestore_chunk_create` | Upper layer input ID. AlreadyExists for occupied status, Busy for recycling process, and an empty Chunk can be explicitly created after recycling is completed. |
| `CreateChunk(id, options)` | `kytestore_chunk_create_with_options` | Specify the correct logical capacity and pre-allocation strategy. |
| `AppendChunk(id, unique_id, expect_offset, data)` | `kytestore_chunk_append_with_result` | The logical starting point must be provided. When CS does not match, return local EOF, node, disk, and instance. |
| `ChunkAppendTask::Write(sdk, data)` | Same as above | The write task saves the expect_offset of a Chunk, and advances after the acknowledgment is successful. |
| `MarkChunkReadOnly(mismatch)` | `kytestore_chunk_mark_readonly` | The client explicitly isolates the Chunk referred to in the acknowledgment, and the server checks the instance and EOF before submitting the journal. |
| `ReadChunk` | `kytestore_chunk_read_allocated` | Exact reading. Failure string is empty. |
| `ReadChunkInto` | `kytestore_chunk_read_into` | Borrow the target buffer. Discard the possibly received partial content after failure. |
| `GetChunkInfo` | `kytestore_chunk_get_info` | observed size / capacity / preallocate / five states / seal time / chunk_journal_sn / recovery marker |
| `TrimChunk / SealChunk / DeleteChunk` | `kytestore_chunk_trim / seal / delete` | Maintenance operations are still written serially to the same Chunk. |

The original C `kytestore_chunk_read` retains the failure status without modifying the output buffer contract. The soft limit for a single Append/Read (including ReadInto) is **16 MiB** (sparse WARNING), and the hard limit is **64 MiB** (exceeding returns `KYTESTORE_REQUEST_TOO_LARGE`). 4 MiB is just an aggregate target. Legitimate large requests are sent independently. The default in-transit budget is 256 MiB. If resources are temporarily insufficient, the request will still return Busy. The SDK Read method reuses the final string after successful allocation in the callback, directly receives and verifies the entire frame's CRC, and clears the output if there is a failure. A normal Append ACK indicates that IO is complete. For issued RPCs that disconnect before a complete response arrives, read, query, and modify operations all return OutcomeUnknown. Reading can be re-initiated, while modifications are handled by the caller for reconciliation. The actual starting point is filled in after receiving a successful response. If it fails, UINT64_MAX is retained. For a complete list of boundary checks, status code tables, exception reconciliation, concurrency, and resource lifecycle, refer to [Stand-alone API contract](single-node-api.md). For performance and connection numbers, see [Performance records](../benchmarks/chunkserver-memory.md#single-node-performance).

RPC uses wire v11. Each connection first sends BindTarget, confirming the target node_id and disk_id. The connection pool shares these IDs with the address version. If the handshake fails to find the correct disk, the process is rechecked immediately. For business requests that fail consecutively three times, the address is rechecked and the handshake is performed again. Business requests that have not sent any bytes can be retried once within the original duration. For writes that have been sent but for which the result is unknown, the caller is responsible for reconciliation. [Target binding and reconnection](../publish/sdk.md#target-binding-and-reconnection) The C header file only uses fixed-width integers, pointers, opaque handles, allocation callbacks, and all error buffers from the caller. The original options/init/open layout is retained. The new options_v2/init_v2/open_v2 is introduced, and the C++ SDK uses version v2. Standard library objects and exceptions do not cross the C ABI. The ELF SONAME is `libkytestore_client.so.4`, and the symbol version is `KYTESTORE_CLIENT_4`. Only 24 `kytestore_*` functions are exported.

## Build and installation

The dependent versions can be found in [THIRD_PARTY.md](../../THIRD_PARTY.md). The static libraries and other static dependencies of Photon must support PIC in order to be linked into the shared library. This version of Photon uses a fixed SHA, and is built with `CMAKE_POSITION_INDEPENDENT_CODE=ON`. The server and library internally use C++20. The installed C++ SDK only requires C++17. The C API can be used directly by the C compiler. The repository program defaults to linking with jemalloc, and requires its development libraries. You can use `-DKYTE_PROCESS_ALLOCATOR=system` to choose the system allocator (including scenarios where only the Client is built). The Client shared library itself does not require the host to use jemalloc.

```sh
cmake -S . -B build-client -DCMAKE_BUILD_TYPE=Release \
  -DKYTE_ENABLE_PHOTON=ON -DKYTE_ENABLE_SPDK=OFF -DBUILD_TESTING=ON \
  -DPHOTON_ROOT=/path/to/photon-build \
  -DLIBAIO_LIBRARY=/path/to/libaio.so \
  -DCMAKE_INSTALL_PREFIX=/path/to/kytestore-install

# Build the Client independently of the server and storage modules.
cmake --build build-client --target kytestore_client -j4
# Build the standalone server.
cmake --build build-client --target kytestore_chunkserver -j4

cmake --build build-client -j4
ctest --test-dir build-client --output-on-failure
cmake --install build-client
```

The default build installs the application-oriented Blob SDK and C ABI. With `KYTE_ENABLE_PHOTON=ON`, the internal single-disk Client is also installed. C/C++ Blob applications can link to `KyteStore::sdk_cpp`, and single-disk tools can link to `KyteStore::client`, while explicitly including the Chunk interface. The complete external project can be verified using the installation package. [Blob interface](../publish/sdk.md#blob-interface) · [Single disk example](../publish/sdk.md#build-a-single-node-chunk-sdk-example)

## Verification

With Photon enabled, the CTest case `client_library_process` starts a separate server, a C application and a C++ SDK application. It verifies six operations, binary payloads, file lengths, 12 caller threads across Chunks, same-Chunk task cursors with concurrent explicit offsets, multiple SDK handles, move ownership, recovery of Writable and Sealed Chunks after orderly restart, and continued Append. The existing `photon_file_process` also covers recovery after SIGKILL. Using a controlled TCP peer, `client_runtime` tests disconnection, uncertain outcomes, replay prevention, count and byte budgets, timeouts, segmented replies after idle periods, and draining during Shutdown. The `client_parallel` case checks parallel channels, single-writer batching, splitting to capacity, uncertain batch outcomes and direct-read failures. Finally, `client_module_boundaries` checks exported shared-library symbols and separation of server and client implementations.

Verification after installation using an independent CMake project:

```sh
cmake -S tests/ut/installed_consumer -B build-consumer \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_PREFIX_PATH=/path/to/kytestore-install \
  -DKYTESTORE_CHUNKSERVER_EXECUTABLE=/absolute/path/to/build-client/kytestore_chunkserver
cmake --build build-consumer -j4
ctest --test-dir build-consumer --output-on-failure
```

The verification items for the standalone installation package can be found in [CMake consumer side](../../tests/ut/installed_consumer/CMakeLists.txt).


## Client observability API

`ChunkSdkOptions::metrics_sample_every` defaults to 64, independently of the ChunkServer setting of the same name. With 0, only counters and queues are collected. With 1, every valid Append or Read is timed. A value N samples each valid request with probability 1/N (range 0–1000000). `ChunkSdk::GetMetrics(ChunkSdkMetrics&)` and `kytestore_client_get_metrics` return a fixed-size snapshot containing no pointers. `ChunkSdk::GetMetricsText(std::string&)` and `kytestore_client_metrics_text` export OpenMetrics 1.0 text. A C caller initializes `struct_size=sizeof(snapshot)` and `version=KYTESTORE_CLIENT_METRICS_VERSION`. C GetInfo uses `KYTESTORE_CHUNK_INFO_VERSION`, and `preallocate` reports the policy selected at creation. Pass `NULL,0` to the text interface to query the required size including the NUL terminator. A short buffer returns InvalidArgument and its contents remain untouched. A production exporter can reserve `KYTESTORE_CLIENT_METRICS_TEXT_CAPACITY` (128 KiB) to handle changes between calls.

```cpp
kytestore::ChunkSdkOptions options;
options.port = 9000;
options.metrics_sample_every = 64;
kytestore::ChunkSdk sdk;
auto status = sdk.Open(options);
if (status.ok()) {
  kytestore::ChunkSdkMetrics snapshot;
  status = sdk.GetMetrics(snapshot);
  // Inspect snapshot.queued, snapshot.oldest_queued_us and snapshot.active_channels.
}
```

Client metrics belong to an SDK handle within the application process. The user exporter can add controlled instance tags for different handles. The SDK does not initiate an HTTP listener or additional reporting threads, nor does it mix client metrics into the server's own snapshots. Pure C/C++17 consumers do not require Photon, Prometheus, Curl, or protobuf header files. The C options_v2 is strictly verified by its current size, and recompilation is required after adding new sampling fields. The old v2 layout is not accepted.

| Timing definition | Phase | Boundary |
|---|---|---|
| Per original request | bridge_wait | First acquisition of ClientCore native bridge lock |
| Per original request | prepare | Resource reservation before calling the thread execution callback, including reacquiring the bridge lock |
| Per original request | queue_wait | Enqueueing to be selected or canceled, including waiting for the channel, coordinating with the Chunk writer and owner scheduling |
| Per original request | execute | Being selected until the result is ready, including the execution time of the aggregate group sharing |
| Per original request | caller_resume | Result ready until the calling thread wakes up and reacquires the lock |
| Per original request | total | After passing the parameter verification until the ClientCore returns. Including the above stages and the management work in between |
| Per dispatched batch | select / dispatch | Owner scan queue, selecting the aggregate group. From selection completion to lane coroutine execution |
| Per dispatched batch | prepare | Establishing connections, offset/capacity queries, and batch splitting preparation |
| Per dispatched batch | request_crc / request_crc_work | Total time for the entire frame CRC phase. The actual time for CRC execution, excluding time spent on collaborative handoffs |
| Per dispatched batch | send / response_wait | writev to the local transmission stack is completed. Waiting for a complete response header |
| Per dispatched batch | response_body / response_crc | Receiving the response body and verifying it. Calculating the CRC for the header and response segments |

The distribution group adopts the sampling method based on the first request, to avoid over-sampling the entire group if any fragment is sampled. Even if a group contains 32 requests, the CRC will only record one group sample. When the capacity is insufficient and the group is split into multiple RPCs, the phase will be added to the original distribution group. `groups` represents the number of distribution groups, which is not equivalent to the number of network RPCs (some requests may not be sent due to preparation failures, and multiple RPCs may be sent during splitting). The request timing and group timing are of different scales. The `execute` phase overlaps with the group phase, and `request_crc_work` is included in `request_crc`. The response CRC also overlaps with the body reception part. They cannot be directly added together, and the P99 values at each layer cannot be added together. Without sampling, no observation samples are generated. Very short operations in microseconds may be recorded as 0.

All queue/request/rejection counts are maintained in full detail. The snapshot version 2 includes queued, preparing, executing, completing, inflight, and byte budget information. It also includes the oldest age of queued requests, peak values, number of requests blocked by active writers, active/peak/retired channels, number of requests/byte rejections, and number of queue timeout occurrences. queued_bytes represents the budget allocated to queued requests (8192 + 2 × payload), not just the pure network payload. Peak values are accumulated since the handle was created. Failed and closed paths also return resources. Requests that are directly rejected due to parameter validation do not enter the ClientCore count. Snapshots are copied under existing bridge locks, and writer_blocked scans the current queued requests. Text encoding is executed outside of locks. It is recommended to perform infrequent retrievals (e.g., every 30 seconds), and do not include text encoding in each request callback.

For detailed performance and queue coverage, see [Client timing and queue reporting](../benchmarks/observability.md#client-metrics-performance).

## Queue and memory limits

`max_inflight_bytes=256 MiB` and `max_inflight_requests=256` limit the total number of preparing, queuing, executing, and completing operations for a Client handle. Each request is charged conservatively at `8192 + 2 × payload_length`. For non-data requests, a charge of 8192 is applied. The quota for a single request is not released upon aggregation. Read allocation callbacks can only be executed after the quota is obtained. Quotas are retained even when RPC operations are completed but the calling thread has not yet retrieved the results, to prevent slow threads from bypassing Read memory limits. If a single request exceeds the total budget, "RequestTooLarge" is returned. If there is no available quota, "Busy" is returned. No unbounded external queue is waited for when the request has not been sent. Quota is reclaimed in case of queue timeout, allocation failure, closure, channel exception, or successful retrieval. The buffer provided by the caller must remain alive until the operation is completed.

Snapshot and OpenMetrics provide metrics such as request_limit / byte_limit, inflight_peak_bytes, and completing_requests. These are the access budgets per handle, not the RSS limits of the entire host process. Applications must plan for the threads created by themselves, the returned Read results, multiple Client handles, and the fixed runtime stack. Do not create unbounded retry thread queues.
