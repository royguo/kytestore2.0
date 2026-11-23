#pragma once
#include "kyte/repair_client.h"
#include <map>

namespace kyte::v2::local {
// Optional single-node fixture. Load completes before the server starts;
// Resolve only reads this immutable snapshot on the storage owner.
class MockRepairTopologyClient final : public RepairTopologyClient {
 public:
  Result Load(const std::string& file);
  Result Resolve(uint64_t id,RepairTopology& out,IoDeadline deadline) override;
 private:
  using Entries=std::map<uint64_t,RepairTopology>;
  using Row=std::array<std::string,15>;
  static bool Add(const Row& fields,Entries& entries);
  Entries entries_;
};
}
