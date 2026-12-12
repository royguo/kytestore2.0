#pragma once

#include "metaserver/blob_validation.h"

namespace kyte::meta {
// A catalog estimate uses published extents and configured protection. No Group lookups or CS
// probes. Page rounding is per unit, ignoring group boundaries, shared metadata and delayed GC.
class BlobUsage {
 public:
  static bool Estimate(uint64_t first, uint64_t end, ReplicaType type, uint16_t copies, kytestore::EcLayout ec,
                       kytestore::NamespaceUsage& out) {
    if (first > end || end - first > kytestore::BlobCreateOptions::kMaxCapacityBytes) return false;
    const auto bytes = end - first;
    if (type == ReplicaType::Replica) {
      if (!BlobValidation::Slots(type, ec, copies)) return false;
      out = {bytes, Allocated(bytes) * copies};
      return true;
    }
    if (copies || !BlobValidation::ValidEc(ec, type)) return false;
    const uint64_t packet = ec.stripe_size_bytes / ec.data_units;
    const auto base = bytes / ec.stripe_size_bytes * packet;
    const auto tail = bytes % ec.stripe_size_bytes;
    // UAW retains a partial stripe as data plus a live redo window per parity unit.
    // Estimate one parity packet for that window. Historical redo and repair copies are excluded.
    const auto full = tail / packet;
    const auto extra = tail % packet;
    uint64_t physical = Allocated(base + packet) * full + Allocated(base) * (ec.data_units - full);
    if (extra) physical += Allocated(base + extra) - Allocated(base);
    if (type == ReplicaType::EcUaw && tail)
      physical += (Allocated(base) + Allocated(std::min(tail, packet))) * ec.parity_units;
    else
      physical += Allocated(base + std::min(tail, packet)) * ec.parity_units;
    out = {bytes, physical};
    return true;
  }

  static bool Add(kytestore::NamespaceUsage& total, const kytestore::NamespaceUsage& part) {
    if (part.logical_bytes > UINT64_MAX - total.logical_bytes ||
        part.physical_bytes > UINT64_MAX - total.physical_bytes)
      return false;
    total.logical_bytes += part.logical_bytes;
    total.physical_bytes += part.physical_bytes;
    return true;
  }

 private:
  static constexpr uint64_t Allocated(uint64_t bytes) {
    using namespace kytestore::protocol;
    return ((bytes + kPayloadBytes - 1) / kPayloadBytes) * kPageBytes;
  }
};
}  // namespace kyte::meta
