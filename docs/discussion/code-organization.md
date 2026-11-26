# Code organization

Starting from 2026-11-17, new and refactored code must follow these conventions:

- The code comments in the source code, test files, build scripts, and documentation examples should all be in English. The `README.md` in the root directory should also be in English. Examples of the public SDK should be based on compilable applications.
- Do not use anonymous namespaces. Private operations of modules are included as private/static members of their respective classes. Auxiliary logic with independent responsibilities uses named utility classes, avoiding the accumulation of cross-domain global utility functions.
- States are classified as objects with a lifecycle. When process-level states must be shared, they are encapsulated by named classes, which define initialization, concurrency, and release constraints. This helps to avoid implicit global mutable states.
- Core struct, enum, configuration, default values, and protocol fields are centrally defined for cross-module sharing. Exclusive worker mailbox, RAII guard, handle, etc., are continued to be placed in their respective classes to avoid expanding the public interface.
- Coding/checksum transmission/IO are separated. Layout, version, and CRC coverage are defined in only one way. Only the current protocol is supported, and no compatibility with old formats is added.
- Users utilize SDKs. Internal RPC Clients, ClientCore, and C ABI maintain the naming convention of Clients. Clients cannot connect to Servers, ChunkFS, SPDK, or management services through shared protocols.
- Chunk is a single-node data unit, whereas Blob is the distributed object that end-users access. The documentation and human-centered diagnostics refer to these physical objects in SPDK as **spdk blob**. Blobstore is the storage layer responsible for managing these objects. When calling upstream APIs, use the original names, such as `spdk_blob_sync_md`.
- Priority control over the allocation and replication of the hot path: The read-only borrowing parameters should use `const&`, `std::string_view`, or `std::span`. Do not construct strings from comparisons/slicing. The data to be held must have clear ownership. During asynchronous or coroutine waiting, the borrowing object must be kept alive. States that are changing concurrently should still have necessary snapshots preserved, and unstable references should not be exposed to avoid instability.
- Fixed-size data structures, enumerated mappings, labels, and pure functions that can be evaluated at compile time should use `constexpr`. Batch buffering should involve pre-allocation and reuse, with ownership transfer using move or container exchanges. Avoid excessive use of `std::move` to prevent breaking down copy elimination. Keep implementations simple, verify key path benefits using Release benchmarks, and avoid introducing complex templates or custom frameworks for syntax forms.

| Responsibility | Entry point |
|---|---|
| Public C ABI status/IO size | `include/kytestore/c/{status,io_limits,client}.h` |
| Single-node SDK parameters | `include/kytestore/chunk_options.h` manages connection limits, creation capacity, pre-allocation, and sealing parameters |
| Physical shard parameters | `include/kytestore/client/chunk_profile.h` is shared by Client, protocol, storage, and repairs |
| Blob creation contract | `include/kytestore/blob_sdk.h` uses the common enumeration of `replica_type.h` |
| SDK and internal Client connection options and default values | `ChunkSdkOptions` in `include/kytestore/chunk_options.h`, internally named `ClientOptions`. The C API initialization function reuses the same set of default values. |
| Internal Client ChunkInfo/statistics/request sources | `include/kytestore/client/types.h`. Incorrect semantics at `client/result.h` |
| Chunk status, Page/PageBuffer/ChunkBuffer, KVRecord, recovery statistics, journal records | `include/kyte/chunk_types.h` |
| Backend, RPC, admin, process memory and binding cores, metrics, `chunk_meta_checkpoint`, journal options and default values | `include/kyte/chunkserver_options.h`. The system continues to use `include/kyte/admission.h` for authorization processes. |
| Process configuration, memory planning, and resource reports | `include/kyte/chunkserver_config.h` |
| Metadata sub-quotas, container allocator, and capacity statistics | `include/kyte/metadata_budget.h`: The default value for the upper limit is set to `chunkserver_options.h`. |
| RPC wire v11 frames and encoding | The `FrameCodec` in `include/kytestore/protocol/chunk_rpc.h` does not depend on Photon/Server. |
| Photon frame transmission/timeout | `PhotonWireIO` in `include/kyte/photon_wire.h` |
| Data page/Sealed footer | `ChunkFormat` in `include/kyte/protocol/chunk_format.h` |
| Byte-endian encoding and decoding for pages and metadata | `MetadataEncoding` from `include/kyte/protocol/metadata_encoding.h` |
| identity / journal / `chunk_meta_checkpoint` | `include/kyte/protocol/metadata_format.h`'s domain-specific format classes |
| SPDK persistent mapping properties | `include/kyte/protocol/spdk_mapping.h`'s `SpdkMappingFormat` |
| admin HTTP boundaries | `include/kyte/protocol/admin_http.h` |
| Node local management interface | `ChunkServerAdminEndpoint` in `include/kyte/chunkserver_admin.h`. An independent module is called AdminServer |
| Metrics snapshots, counts, and buckets | `include/kyte/metrics_types.h`". Encoding and reporter interface are located in `include/kyte/metrics.h` |
| IO tiering phases, request context, and resource statistics | `include/kyte/io_metrics.h`. Explicit passing, no need for thread_local for the current request |
| Standard Remote Write schema | `proto/prometheus/remote_write.proto`, CMake generates the code. No private upload shell. |
| General numerical analysis, time, thread ID | `SystemUtil` in `include/kytestore/system_util.h` |
| Metadata FD/directory resources and synchronous IO | `IoUtil` in `include/kyte/io_util.h` |
| Photon stack/safety fiber construction | `include/kyte/photon_memory.h`'s `PhotonMemory` |
| Auxiliary thread affinity | `ThreadPlacement` in `include/kytestore/thread_placement.h` |
| Pre-check upon startup/Policy scope | `ProcessResources` in `include/kyte/process_resources.h` |

When checking the source code corresponding to the current build directory, you can run `rg -n 'namespace\s*\{' include src tools tests` from the root directory of the repository. Implementations and tests for the same module use named scopes, and the private state of files should be retained within internal links.
