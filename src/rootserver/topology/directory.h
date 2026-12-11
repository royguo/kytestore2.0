#pragma once
#include <optional>
#include <vector>

#include "client/result.h"
#include "kytestore/c/topology.h"

namespace kyte::root::topology {
using kytestore::client::Code;
using kytestore::client::Result;
using Member = kytestore_topology_member_t;
enum class Op : uint8_t { Join, Renew, Leave, List };
struct Request {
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
struct Record {
  Member member{};          // Public endpoint and shard.
  std::string incarnation;  // Private identity authorizing renewal or departure.
  uint32_t ttl_ms = 0;      // Granted lifetime.
  uint64_t expires_us = 0;  // Deadline on the authoritative metastore clock.
  uint64_t sequence = 0;    // Last accepted renewal, for idempotent transport retries.
};
// All operations see one serializable scope transaction. Provider failures abort the entire operation.
class Rows {
 public:
  virtual ~Rows() = default;
  virtual std::optional<std::string> Get(std::string_view key) = 0;
  virtual void Put(std::string_view key, std::string_view value) = 0;
  virtual void Erase(std::string_view key) = 0;
  virtual std::vector<std::string> Members() = 0;
};
class Directory {
 public:
  static constexpr size_t kMaxMembers = UINT16_MAX;
  static Result Validate(const Request&);
  static Result Apply(Rows&, uint64_t now_us, const Request&, Reply&);
  static std::string Prefix(const Request&);
};
}  // namespace kyte::root::topology
