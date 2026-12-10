#pragma once

#include <cstdint>
#include <string>

#include "kytestore/c/client.h"
#include "kytestore/transport.h"

namespace kytestore {
struct ChunkServerTarget {
  std::string node_id;  // Stable machine identity used in the bind handshake.
  std::string disk_id;  // Stable physical disk identity used in the bind handshake.
  bool Empty() const { return node_id.empty() && disk_id.empty(); }
  bool Valid() const {
    return !node_id.empty() && node_id.size() <= KYTESTORE_NODE_ID_MAX && node_id.find('\0') == node_id.npos &&
           !disk_id.empty() && disk_id.size() <= KYTESTORE_DISK_ID_MAX && disk_id.find('\0') == disk_id.npos;
  }
  bool operator==(const ChunkServerTarget& other) const { return node_id == other.node_id && disk_id == other.disk_id; }
};
enum class ChunkListenerMode { Tcp, Rdma, Both };

struct ChunkServerEndpoint {
  static constexpr size_t kMaxHostBytes = 253;
  std::string ip;          // Network address of the service.
  uint16_t port = 0;       // TCP port. Zero when TCP is not advertised.
  uint16_t rdma_port = 0;  // Native RC data port on the same service IP. Zero when RDMA is not advertised.
  bool HasPort() const { return port || rdma_port; }
  bool SharesListener(const ChunkServerEndpoint& other) const {
    return ip == other.ip && ((port && port == other.port) || (rdma_port && rdma_port == other.rdma_port));
  }
  bool operator==(const ChunkServerEndpoint&) const = default;
};
// Direct connection and queue limits for one ChunkServer.
struct ChunkSdkOptions {
  static constexpr char kDefaultHost[] = "127.0.0.1";
  static constexpr uint16_t kDefaultPort = 0;
  static constexpr uint64_t kDefaultTimeoutUs = 5000000, kMaxTimeoutUs = 60000000;
  static constexpr uint32_t kDefaultInflightRequests = 256, kMaxInflightRequests = 65536;
  static constexpr uint32_t kDefaultConnections = 2, kMaxConnections = 64;
  static constexpr uint32_t kMaxAppendBatch = 64, kDefaultAppendBatch = kMaxAppendBatch;
  static constexpr uint64_t kDefaultMetricsSampleEvery = 64, kMaxMetricsSampleEvery = 1000000;
  static constexpr uint32_t kDefaultTargetRefreshFailures = 3, kMaxTargetRefreshFailures = 16;
  static constexpr uint64_t kTargetRetryBackoffUs = 10000;
  static constexpr uint64_t kIdlePeerProbeUs = 1000000;
  static constexpr unsigned kDeleteReconcileRetries = 2;

  std::string host = kDefaultHost;                                 // Initial ChunkServer address.
  uint16_t port = kDefaultPort;                                    // Initial RPC port.
  uint64_t timeout_us = kDefaultTimeoutUs;                         // Per-request deadline in microseconds.
  uint32_t max_inflight_requests = kDefaultInflightRequests;       // Maximum active requests.
  uint64_t max_inflight_bytes = KYTESTORE_DEFAULT_INFLIGHT_BYTES;  // Maximum bytes charged to active requests.
  uint32_t max_connections = kDefaultConnections;                  // Maximum RPC transport lanes.
  uint32_t max_append_batch = kDefaultAppendBatch;                 // Maximum logical appends in a single RPC.
  uint64_t metrics_sample_every = kDefaultMetricsSampleEvery;      // Sampling divisor for client timing.
  uint16_t rdma_port = 0;                                          // Initial RDMA port of the same disk.
  TransportProtocol transport_protocol = TransportProtocol::kTCP;  // Preferred advertised transport.
  kytestore_rdma_params_t rdma_params{};  // Optional ceilings proposed on each RDMA lane of this disk client.
  ChunkServerTarget target;               // Expected stable node and disk identity.
  uint32_t target_refresh_failures = kDefaultTargetRefreshFailures;  // Failures before looking up the target again.
  kytestore_resolve_target_fn resolve_target = nullptr;              // Route refresh function.
  void* resolve_context = nullptr;                                   // Caller-owned context for the route refresh.
};

// Explicit creation requires a positive capacity in logical bytes.
struct ChunkCreateOptions {
  uint64_t capacity = 0;     // Requested logical Chunk capacity in bytes.
  bool preallocate = false;  // Reserve physical storage at creation when set.
};

// Identifies one controller recovery of the old writer. The first freeze binds
// both values to the physical UID. Each retry and the final seal reuse this pair.
struct ChunkFreezeToken {
  uint64_t writer_epoch = 0;         // Writer generation being fenced.
  uint64_t freeze_operation_id = 0;  // Stable identity of the MS freeze decision.
  constexpr bool Empty() const { return !writer_epoch && !freeze_operation_id; }
  constexpr bool Valid() const { return writer_epoch && freeze_operation_id; }
  constexpr bool operator==(const ChunkFreezeToken& other) const {
    return writer_epoch == other.writer_epoch && freeze_operation_id == other.freeze_operation_id;
  }
};

// Reuse the same decision and local instance identity on a retry.
struct ChunkSealOptions {
  uint64_t final_size = 0;    // Final logical EOF in bytes.
  uint64_t revision = 0;      // Positive revision supplied by the caller.
  uint64_t seal_time = 0;     // Same value for every replica of this decision.
  uint64_t unique_id = 0;     // Local instance from GetChunkInfo or an Append receipt.
  ChunkFreezeToken freeze{};  // Required when finalizing a frozen instance.
};
}  // namespace kytestore
