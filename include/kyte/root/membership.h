#pragma once

#include "kytestore/chunk_options.h"
#include "kytestore/client/result.h"
#include <array>
#include <vector>

namespace kyte::root {
using kytestore::ChunkServerEndpoint;
using kytestore::client::Code;
using kytestore::client::Result;

struct LeasePolicy {
  static constexpr uint64_t kDefaultIntervalSeconds = 60, kMaxIntervalSeconds = 86400;
  static constexpr uint64_t LeaseMicros(uint64_t seconds) { return 2 * seconds * 1000000; }
};
struct ChunkServerReport {
  std::string node_id;
  ChunkServerEndpoint endpoint;
  // Each process reports just its own disk, even on a multi-disk node.
  std::array<std::string, 1> disk_ids;
  uint64_t interval_seconds = LeasePolicy::kDefaultIntervalSeconds;
  std::string attempt_id;
  uint64_t heartbeat_sn = 1;
};
struct RootHeartbeatReply {
  Result status;
  uint64_t session = 0, retry_after_us = 0;
};
class Membership {
 public:
  virtual ~Membership() = default;
  virtual RootHeartbeatReply Report(const ChunkServerReport&, uint64_t session) = 0;
  virtual Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint,
                         uint64_t timeout_us = UINT64_MAX) const = 0;
};
class MembershipPolicy {
 public:
  static Result CheckHeartbeat(const ChunkServerReport&, uint64_t previous_sn, uint64_t previous_period);
  static Result Validate(const ChunkServerReport&);
  static bool Conflicts(const ChunkServerReport& incoming, std::string_view disk, const ChunkServerEndpoint& old);
  static Result CheckSession(uint64_t requested, uint64_t current, bool same_endpoint);
  static Result ParseEndpoints(std::string_view list, std::vector<ChunkServerEndpoint>& endpoints);
};
}  // namespace kyte::root
