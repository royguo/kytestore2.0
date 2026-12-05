#pragma once

#include <algorithm>

#include "metaserver/blob_validation.h"

namespace kyte::meta {
class GroupGrantPolicy {
 public:
  static constexpr uint64_t kHorizonBytes = UINT64_C(4) << 30;

  // Replicas share a logical address space. EC can use only complete packets on each data unit.
  static constexpr uint64_t PayloadBytes(const BlobState& blob, uint64_t unit_bytes) {
    if (!BlobValidation::IsEc(blob.replica_type)) return unit_bytes;
    const auto packet = blob.ec.data_units ? blob.ec.stripe_size_bytes / blob.ec.data_units : 0;
    return packet ? (unit_bytes / packet) * blob.ec.stripe_size_bytes : 0;
  }

  struct Size {
    uint64_t groups = 0;      // Groups whose numeric IDs can be reserved together, without selecting their targets.
    uint32_t placements = 0;  // Groups with complete target assignments returned in the next bounded response.
  };

  // A short hint applies to retained bytes, including on reopen after a head truncation. After the hint is
  // reached, plan another full horizon. The confirmed absolute EOF can precede a nominal Group boundary.
  static constexpr Size Plan(const BlobState& blob, uint64_t expected, uint64_t end, uint64_t unit_bytes,
                             uint32_t window_limit) {
    if (end < blob.first_valid_offset || end >= blob.CapacityEnd()) return {};
    const auto payload = PayloadBytes(blob, unit_bytes);
    const auto slots = BlobValidation::Slots(blob.replica_type, blob.ec, blob.replica_count);
    if (!payload || !slots) return {};
    const auto retained = end - blob.first_valid_offset;
    const auto bytes = std::min(blob.CapacityEnd() - end, expected > retained ? expected - retained : kHorizonBytes);
    const auto groups = 1 + (bytes - 1) / payload;
    const auto page = 1 + (std::min(bytes, kHorizonBytes) - 1) / payload;
    return {groups, static_cast<uint32_t>(std::min<uint64_t>(
                        {page, window_limit, GroupGrant::kMaxWindow, GroupGrant::kMaxTargets / slots}))};
  }
};
}  // namespace kyte::meta
