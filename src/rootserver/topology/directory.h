#pragma once
#include <optional>

#include "protocol/topology/types.h"

namespace kyte::root::topology {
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
  static Result Apply(Rows&, uint64_t now_us, const Request&, Reply&);
  static std::string Prefix(const Request&);
};
}  // namespace kyte::root::topology
