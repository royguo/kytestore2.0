#pragma once

#include <cstdint>
#include <string>

#include "kytestore/c/client.h"

namespace kytestore {
struct ChunkServerTarget {
  std::string node_id, disk_id;
  bool Empty() const { return node_id.empty() && disk_id.empty(); }
  bool Valid() const {
    return !node_id.empty() && node_id.size() <= KYTESTORE_NODE_ID_MAX && node_id.find('\0') == node_id.npos &&
           !disk_id.empty() && disk_id.size() <= KYTESTORE_DISK_ID_MAX && disk_id.find('\0') == disk_id.npos;
  }
  bool operator==(const ChunkServerTarget& other) const { return node_id == other.node_id && disk_id == other.disk_id; }
};
struct ChunkServerEndpoint {
  static constexpr size_t kMaxHostBytes = 253;
  std::string ip;
  uint16_t port = 0;
  bool operator==(const ChunkServerEndpoint& other) const { return ip == other.ip && port == other.port; }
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

  std::string host = kDefaultHost;
  uint16_t port = kDefaultPort;
  uint64_t timeout_us = kDefaultTimeoutUs;
  uint32_t max_inflight_requests = kDefaultInflightRequests;
  uint64_t max_inflight_bytes = KYTESTORE_DEFAULT_INFLIGHT_BYTES;
  uint32_t max_connections = kDefaultConnections;
  uint32_t max_append_batch = kDefaultAppendBatch;
  uint64_t metrics_sample_every = kDefaultMetricsSampleEvery;
  ChunkServerTarget target;
  uint32_t target_refresh_failures = kDefaultTargetRefreshFailures;
  kytestore_resolve_target_fn resolve_target = nullptr;
  void* resolve_context = nullptr;
};

// Explicit creation requires a positive capacity in logical bytes.
struct ChunkCreateOptions {
  uint64_t capacity = 0;
  bool preallocate = false;
};

// Identifies one controller recovery of the old writer. The first freeze binds
// both values to the physical UID. Each retry and the final seal reuse this pair.
struct ChunkFreezeToken {
  uint64_t writer_epoch = 0, freeze_operation_id = 0;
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
