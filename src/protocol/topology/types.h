#pragma once
#include <vector>

#include "client/result.h"
#include "kytestore/c/topology.h"

namespace kyte::root::topology {
inline constexpr size_t kMaxMembers = UINT16_MAX;
inline constexpr uint32_t kMaxLeaseMs = 86400000;
using kytestore::client::Code;
using kytestore::client::Result;
using Member = kytestore_topology_member_t;
enum class Op : uint8_t { Join, Renew, Leave, List };
struct Request {
  Result Validate() const;
  Op op{};                  // Directory operation.
  uint64_t cluster = 0;     // Expected physical cluster obtained through RS discovery.
  uint16_t ns = 0;          // Business namespace within the cluster.
  std::string group;        // Plugin-selected, byte-exact instance scope.
  uint16_t shards = 0;      // Required immutable shard count.
  std::string incarnation;  // SDK-generated stable join identity and membership credential.
  Member member{};          // Address and role on join, assigned ID on subsequent requests.
  uint32_t ttl_ms = 0;      // Membership lifetime on join, in milliseconds.
  uint64_t sequence = 0;    // Consecutive renewal number, zero for other operations.
};
struct Reply {
  Member member{};              // Assigned member for join and renew.
  uint32_t remaining_ms = 0;    // Time remaining at the authoritative store clock.
  std::vector<Member> members;  // Ordered live membership for a single snapshot.
};
}  // namespace kyte::root::topology
