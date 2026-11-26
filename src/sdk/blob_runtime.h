#pragma once
#include "blob_connections.h"
#include "blob_read_maps.h"
#include "blob_sessions.h"

namespace kytestore::blob {
struct BlobRuntime {
  BlobRuntime(std::vector<ChunkServerEndpoint> roots, const kytestore_blob_sdk_options_t& options)
      : memory(options.max_memory_bytes ? options.max_memory_bytes : KYTESTORE_BLOB_DEFAULT_MEMORY_BYTES),
        base(memory),
        directory(
            memory, std::move(roots),
            options.request_timeout_ms ? options.request_timeout_ms : uint32_t{KYTESTORE_BLOB_DEFAULT_TIMEOUT_MS}),
        read_maps(directory, metrics, memory),
        disks(directory, metrics, memory,
              options.read_source_timeout_ms ? options.read_source_timeout_ms
                                             : uint32_t{KYTESTORE_BLOB_DEFAULT_READ_SOURCE_TIMEOUT_MS},
              options.read_source_cooldown_ms ? options.read_source_cooldown_ms
                                              : uint32_t{KYTESTORE_BLOB_DEFAULT_READ_SOURCE_COOLDOWN_MS},
              options.io_threads ? options.io_threads : uint32_t{KYTESTORE_BLOB_DEFAULT_IO_THREADS},
              options.max_inflight_rpcs ? options.max_inflight_rpcs : uint32_t{KYTESTORE_BLOB_DEFAULT_INFLIGHT_RPCS}),
        sessions(directory, memory) {
    base.Grow(sizeof(BlobRuntime) + 1024 + 8 * options.rootserver_endpoints.size);
  }
  memory::InstanceBudget memory;       // Budget shared by all handles of this SDK.
  memory::InstanceBudget::Lease base;  // Base memory charged to the runtime.
  BlobMetrics metrics;                 // SDK-local counters.
  BlobDirectory directory;             // RootServer discovery and MS calls.
  BlobReadMaps read_maps;              // Shared read-map refresh coordinator.
  BlobConnections disks;               // Reusable disk clients and source state.
  BlobSessions sessions;               // Writer-session renewal scheduler.
};

}  // namespace kytestore::blob
