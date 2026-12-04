#pragma once

#include <atomic>
#include <map>
#include <memory>
#include <mutex>

#include "../client/cooperative_condition.h"
#include "../client/pooled_chunk_client.h"
#include "kyte/io_deadline.h"
#include "kyte/meta/maintenance.h"
#include "kyte/meta/service_options.h"
#include "kyte/protocol/openmetrics_counters.h"
#include "kyte/root/membership.h"

namespace kyte::meta {
// Each live entry owns the bound CS client for one disk. Cold discovery and dialing run outside the cache mutex.
class ControlDisks {
 public:
  ControlDisks(root::Membership& roots, std::string seeds, unsigned depth,
               size_t cache_capacity = ServiceOptions::kMaxCachedDisks)
      : roots_(roots), seeds_(std::move(seeds)), depth_(depth), cache_capacity_(cache_capacity) {}
  Status Get(const Call&, const ReplicaSlot&, const v2::local::IoDeadline&, std::shared_ptr<kytestore::ChunkSdk>&);
  void Metrics(protocol::OpenMetricsCounters&) const;

 private:
  struct Entry {
    kytestore_resolver_config_t resolver{};         // RS seeds and namespace retained for identity-checked reconnects.
    kytestore::client::PooledChunkClient client;    // Closed before its resolver and the containing runtime.
    kytestore::client::CooperativeCondition ready;  // Wakes concurrent callers after the first dial finishes.
    Status status;                                  // Shared outcome of the current opening attempt.
    bool opening = true;                            // Entry exists before the potentially blocking RS lookup.
    bool dependency = false;                        // Discovery failed before contacting the physical target.
    uint64_t used = 0;                              // Monotonic access order for bounded idle eviction.
  };
  Status Dial(const Call&, const ReplicaSlot&, const v2::local::IoDeadline&, Entry&);
  static constexpr unsigned kNetworkThreads = 2;
  root::Membership& roots_;
  const std::string seeds_;
  const unsigned depth_;
  const size_t cache_capacity_;
  std::once_flag init_;
  std::unique_ptr<kytestore_io_pool, decltype(&kytestore_io_pool_destroy)> pool_{nullptr, kytestore_io_pool_destroy};
  mutable std::mutex mutex_;
  std::map<std::pair<std::string, std::string>, std::shared_ptr<Entry>> entries_;
  uint64_t clock_ = 0;
  std::atomic<uint64_t> hits_{}, dials_{}, evictions_{};
};
}  // namespace kyte::meta
