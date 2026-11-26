#pragma once

#include <array>
#include <optional>
#include <vector>

#include "kytestore/chunk_options.h"
#include "kytestore/client/result.h"

namespace kyte::control {
struct RetryBudget;
}

namespace kyte::root {
using kytestore::ChunkServerEndpoint;
using kytestore::client::Code;
using kytestore::client::Result;

struct LeasePolicy {
  static constexpr uint64_t kRpcTimeoutUs = 3000000;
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
  std::optional<ChunkServerEndpoint> observer;  // Local affinity for an address takeover.
  bool accepts_new_groups = true;
};
// remaining_lease_us is the confirmed time left at the primary, including on a replay.
struct RootHeartbeatReply {
  Result status;
  uint64_t session = 0, retry_after_us = 0, remaining_lease_us = 0;
  std::optional<ChunkServerEndpoint> observer;
};
struct LiveDisk {
  std::string node_id, disk_id;
  ChunkServerEndpoint endpoint;
  uint64_t session = 0;
  // Placement eligibility and the remaining lease at the time of the directory query.
  bool accepts_new_groups = true;
  uint64_t remaining_lease_us = UINT64_MAX;
};
// Each page reads one snapshot. A full page can be continued after its last disk ID.
struct DiskPage {
  static constexpr size_t kDefaultEntries = 64, kMaxEntries = 1024;
  std::string after_disk_id;
  uint64_t limit = kDefaultEntries;
};
// A discovery result is published only after every page has been read.
struct ServiceDirectory {
  uint64_t namespace_id = 0;
  std::vector<ChunkServerEndpoint> metaservers;
};
struct MetaServerReport {
  ChunkServerEndpoint endpoint;
  std::string instance_id;
  uint64_t heartbeat_sn = 0;
  uint64_t interval_seconds = LeasePolicy::kDefaultIntervalSeconds;
};
class Membership {
 public:
  virtual ~Membership() = default;
  virtual RootHeartbeatReply Report(const ChunkServerReport&, uint64_t session) = 0;
  virtual Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t timeout_us = UINT64_MAX) const = 0;
  virtual Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint& endpoint,
                         uint64_t timeout_us = UINT64_MAX, uint64_t* session = nullptr) const = 0;
};
class RootService : public Membership {
 public:
  virtual Result Discover(ServiceDirectory&, uint64_t timeout_us = UINT64_MAX) const = 0;
  virtual Result Discover(ServiceDirectory&, control::RetryBudget&) const;
  virtual Result PublishMeta(const MetaServerReport&) = 0;
};
class MembershipPolicy {
 public:
  static Result Validate(const DiskPage&);
  static Result Validate(const MetaServerReport&);
  static bool ValidEndpoint(const ChunkServerEndpoint&);
  static Result CheckHeartbeat(const ChunkServerReport&, uint64_t previous_sn, uint64_t previous_period,
                               bool previous_accepts_new_groups);
  static Result Validate(const ChunkServerReport&);
  static bool Conflicts(const ChunkServerReport& incoming, std::string_view disk, const ChunkServerEndpoint& old);
  static Result CheckSession(uint64_t requested, uint64_t current, bool same_endpoint);
  static Result ValidateEndpoints(const std::vector<ChunkServerEndpoint>&);
  static Result ParseEndpoints(std::string_view list, std::vector<ChunkServerEndpoint>& endpoints);
};
}  // namespace kyte::root
