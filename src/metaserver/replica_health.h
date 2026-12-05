#pragma once

#include "metaserver/store.h"

namespace kyte::meta {
class ReplicaHealthPolicy {
 public:
  // A healthy observation can restore serving eligibility only within the adopted EOF coverage.
  static bool CanReadSlot(const GroupRecord&, size_t slot);
  static uint64_t ReadableSlots(const GroupRecord&);
  static bool CanRebuild(const GroupRecord&, size_t slot);
  static std::optional<kytestore::client::ChunkRepairRequest> RepairScope(const GroupRecord&, size_t slot);
};
}  // namespace kyte::meta
