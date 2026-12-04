#include "kyte/meta/replica_health.h"

#include <bit>

#include "kyte/meta/blob_validation.h"
#include "kyte/protocol/read_sources.h"

namespace kyte::meta {
bool ReplicaHealthPolicy::CanReadSlot(const GroupRecord& group, size_t slot) {
  if (slot >= group.chunk.plan.replicas.size() || slot >= ReadMapInfo::kMaxSlots ||
      !((group.chunk.eligible_slots & ~group.isolated_slots) & (UINT64_C(1) << slot)))
    return false;
  if (slot >= group.observations.size()) return true;
  const auto& observation = group.observations[slot];
  if (!observation) return true;
  const auto state = observation->info.disposition;
  return state.health == kytestore::ReplicaHealth::Healthy && state.phase != kytestore::ChunkPhase::LogicalDeleted;
}

uint64_t ReplicaHealthPolicy::ReadableSlots(const GroupRecord& group) {
  if (group.observations.size() > group.chunk.plan.replicas.size() ||
      group.chunk.plan.replicas.size() > ReadMapInfo::kMaxSlots)
    throw StoreFailure{{KYTESTORE_CORRUPTION, "replica observations exceed the group width"}};
  uint64_t mask = group.chunk.eligible_slots & ~group.isolated_slots &
                  protocol::ReadSources::Mask(group.chunk.plan.replicas.size());
  for (size_t i = 0; i < group.observations.size(); ++i) {
    if (group.observations[i] && !CanReadSlot(group, i)) mask &= ~(UINT64_C(1) << i);
  }
  return mask;
}

bool ReplicaHealthPolicy::CanRebuild(const GroupRecord& g, size_t slot) {
  const auto& p = g.chunk.plan;
  if (g.state != GroupState::Sealed || slot >= p.replicas.size()) return false;
  if (g.durable.size() != p.replicas.size() || (g.chunk.uaw && g.chunk.uaw->units.size() != p.replicas.size()))
    throw StoreFailure{{KYTESTORE_CORRUPTION, "sealed evidence differs from the group width"}};
  uint64_t donors = ReadableSlots(g) & ~(UINT64_C(1) << slot);
  for (size_t i = 0; i < p.replicas.size(); ++i)
    if (!g.durable[i] || !p.replicas[i].unique_id) donors &= ~(UINT64_C(1) << i);
  if (p.replica_type == ReplicaType::Replica) return donors != 0;
  if (!BlobValidation::ValidEc(p.ec, p.replica_type) ||
      p.replicas.size() != BlobValidation::Slots(p.replica_type, p.ec, p.replica_count) || !p.packet_bytes ||
      uint64_t(p.packet_bytes) * p.ec.data_units != p.ec.stripe_size_bytes)
    throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid sealed EC geometry"}};
  if (!g.chunk.trim.ranges.empty()) return false;  // The CS has no per-shard EC discard projection.
  if (!BlobValidation::SealedUnitEnd(g.chunk, slot)) return true;
  const unsigned k = p.ec.data_units, formal = k + p.ec.parity_units;
  if (slot >= formal) return false;  // Historical redo requires a copy of that ordinal.
  if ((!g.chunk.uaw || g.chunk.uaw->parity_prefix) &&
      std::popcount(donors & protocol::ReadSources::Mask(formal)) < int(k))
    return false;
  if (g.chunk.uaw && slot < k && BlobValidation::SealedUnitEnd(g.chunk, slot) > g.chunk.uaw->parity_prefix / k) {
    const auto bytes = g.chunk.uaw->protected_length - g.chunk.uaw->parity_prefix;
    if (!bytes || bytes >= p.ec.stripe_size_bytes)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid sealed UAW tail extent"}};
    const unsigned used = (bytes + p.packet_bytes - 1) / p.packet_bytes;
    if (std::popcount(donors & protocol::ReadSources::Mask(used)) + std::popcount(donors >> formal) < int(used))
      return false;
  }
  return true;
}

std::optional<kytestore::client::ChunkRepairRequest> ReplicaHealthPolicy::RepairScope(const GroupRecord& group,
                                                                                      size_t slot) {
  using kytestore::client::RepairKind;
  if (group.state != GroupState::Sealed || group.RetiringBinding(slot) || slot >= group.observations.size() ||
      !group.observations[slot])
    return std::nullopt;
  const auto& info = group.observations[slot]->info;
  if (info.disposition.health == kytestore::ReplicaHealth::Healthy) return std::nullopt;

  kytestore::client::ChunkRepairRequest request{info.id, RepairKind::WholeChunk};
  if (info.disposition.health != kytestore::ReplicaHealth::BrokenReadOnly || !group.chunk.trim.ranges.empty())
    return request;
  if (info.damage_reasons == KYTESTORE_DAMAGE_MISSING_SUFFIX) {
    request.kind = RepairKind::MissingTail;
  } else if (info.damage_reasons == KYTESTORE_DAMAGE_PAGE_CRC && info.damage_range_count == 1 &&
             info.damaged_pages[0].count) {
    request.kind = RepairKind::Pages;
    request.first_page = info.damaged_pages[0].first;
    request.page_count = info.damaged_pages[0].count;
  }
  return request;
}
}  // namespace kyte::meta
