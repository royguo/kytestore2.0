#include <cassert>

#include "metaserver/replica_health.h"

namespace kytestore::tests::metaserver_replica_health {
using namespace kyte::meta;

void CheckRelocationSources() {
  GroupRecord group;
  group.state = GroupState::Sealed;
  auto& plan = group.chunk.plan;
  plan.replicas.resize(3);
  for (auto& slot : plan.replicas) slot.unique_id = 7;
  group.durable.assign(3, true);
  assert(ReplicaHealthPolicy::ReadableSlots(group) == 7);
  group.isolated_slots = 5;
  assert(ReplicaHealthPolicy::CanRebuild(group, 0));
  group.durable[1] = false;
  assert(!ReplicaHealthPolicy::CanRebuild(group, 0));
  plan.replica_type = ReplicaType::EcAw;
  plan.ec = {2, 1, 8192};
  plan.packet_bytes = 4096;
  group.chunk.seal_length = 8192;
  group.durable[1] = true;
  assert(!ReplicaHealthPolicy::CanRebuild(group, 0));
  group.isolated_slots = 1;
  assert(ReplicaHealthPolicy::CanRebuild(group, 0));

  plan.replica_type = ReplicaType::EcUaw;
  plan.replicas.resize(4);
  plan.replicas.back().unique_id = 8;
  group.durable.push_back(true);
  auto& uaw = group.chunk.uaw.emplace();
  uaw.parity_prefix = 8192;
  uaw.protected_length = 9000;
  uaw.units.resize(4);
  uaw.units[0].valid_end = 4096 + 808;
  uaw.units[3].valid_end = 1024;
  group.isolated_slots = 9;  // Two formal donors, but no source for the first tail packet.
  assert(!ReplicaHealthPolicy::CanRebuild(group, 0));
  group.isolated_slots = 1;
  assert(ReplicaHealthPolicy::CanRebuild(group, 0));
  assert(!ReplicaHealthPolicy::CanRebuild(group, 3));  // A historical redo unit requires its own record stream.
  group.chunk.trim.ranges.push_back({0, 1});
  assert(!ReplicaHealthPolicy::CanRebuild(group, 0));
}

int Entry(int, char**) {
  CheckRelocationSources();
  GroupRecord group;
  constexpr size_t last = ReadMapInfo::kMaxSlots - 1;
  constexpr uint64_t high_bit = UINT64_C(1) << last;
  group.chunk.plan.replicas.resize(last + 1);
  group.chunk.eligible_slots = high_bit | 1;
  assert(ReplicaHealthPolicy::ReadableSlots(group) == (high_bit | 1));

  group.observations.resize(last + 1);
  group.observations[1].emplace();
  assert(!ReplicaHealthPolicy::CanReadSlot(group, 1));  // Healthy, outside adopted coverage.
  assert(!ReplicaHealthPolicy::CanReadSlot(group, last + 1));
  auto& info = group.observations[last].emplace().info;
  info.id = 123;
  info.disposition.health = ReplicaHealth::BrokenReadOnly;
  info.damage_reasons = KYTESTORE_DAMAGE_PAGE_CRC;
  info.damage_range_count = 1;
  info.damaged_pages[0] = {7, 2};
  group.state = GroupState::Active;
  assert(ReplicaHealthPolicy::ReadableSlots(group) == 1);
  assert(!ReplicaHealthPolicy::RepairScope(group, last));

  group.state = GroupState::Sealed;
  const auto pages = ReplicaHealthPolicy::RepairScope(group, last);
  assert(pages && pages->chunk_id == info.id && pages->kind == client::RepairKind::Pages && pages->first_page == 7 &&
         pages->page_count == 2);
  info.damage_range_count = 2;
  assert(ReplicaHealthPolicy::RepairScope(group, last)->kind == client::RepairKind::WholeChunk);
  info.damage_reasons = KYTESTORE_DAMAGE_MISSING_SUFFIX;
  assert(ReplicaHealthPolicy::RepairScope(group, last)->kind == client::RepairKind::MissingTail);
  group.chunk.trim.ranges.push_back({0, 1});
  assert(ReplicaHealthPolicy::RepairScope(group, last)->kind == client::RepairKind::WholeChunk);
  group.chunk.trim.ranges.clear();
  info.disposition.health = ReplicaHealth::BrokenNotAvailable;
  assert(ReplicaHealthPolicy::RepairScope(group, last)->kind == client::RepairKind::WholeChunk);
  group.state = GroupState::Retired;
  assert(!ReplicaHealthPolicy::RepairScope(group, last));

  info.disposition = ChunkStatus::LogicalDeleted;
  assert(ReplicaHealthPolicy::ReadableSlots(group) == 1);
  info.disposition = ChunkStatus::Sealed;
  assert(ReplicaHealthPolicy::ReadableSlots(group) == (high_bit | 1));
  group.state = GroupState::Sealed;
  assert(!ReplicaHealthPolicy::RepairScope(group, last));
  return 0;
}
}  // namespace kytestore::tests::metaserver_replica_health
