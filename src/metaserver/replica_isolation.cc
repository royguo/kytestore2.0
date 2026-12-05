#include <algorithm>

#include "metaserver/blob_validation.h"
#include "metaserver/replica_health.h"
#include "metaserver/service.h"

namespace kyte::meta {
void Service::ScheduleCheck(Transaction& tx, GroupRecord& g, uint16_t slot, uint64_t first_failed_us) {
  if ((g.state != GroupState::Sealed && g.state != GroupState::Active) ||
      (!g.chunk.plan.replicas[slot].unique_id && !g.creation_tag) ||
      std::ranges::find(g.incidents, slot, &SlotIncident::slot) != g.incidents.end())
    return;
  const auto id =
      Enqueue(tx, g, g.chunk.plan.replicas[slot], CheckChunkWork{g.chunk.plan.writer_epoch}, g.NextDecision());
  g.incidents.push_back({slot, id, first_failed_us});
  Save(tx, g);
}

Status Service::RequestChunkCheck(const Call& c, const ChunkCheckHint& hint) {
  if (hint.blob.high != c.namespace_id || !hint.blob.low || !hint.group_id || !hint.target.Valid() || !hint.unit_id ||
      !hint.unique_id)
    return {KYTESTORE_INVALID_ARGUMENT, "chunk inspection requires a bound instance"};
  return Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    const auto* row = tx.Get<GroupRecord>({Table::Group, hint.group_id});
    if (!row || (row->state != GroupState::Active && row->state != GroupState::Sealed))
      return {KYTESTORE_NOT_FOUND, "no published group to inspect"};
    const auto& plan = row->chunk.plan;
    const auto i = hint.slot;
    if (row->blob.high != hint.blob.high || row->blob.low != hint.blob.low || i >= plan.replicas.size() ||
        hint.target != plan.replicas[i].target || hint.unit_id != plan.replicas[i].unit_chunk_id ||
        hint.unique_id != plan.replicas[i].unique_id)
      return {KYTESTORE_CONFLICT, "inspection hint names a superseded binding"};
    if (hint.read_end) {
      const auto expected =
          row->chunk.uaw ? row->chunk.uaw->units.at(i).valid_end
                         : BlobValidation::FormalEnd(
                               plan, row->state == GroupState::Sealed ? row->chunk.mapped_length : row->confirmed);
      if (hint.read_end > expected) return {KYTESTORE_OUT_OF_RANGE, "read hint exceeds the published unit range"};
    }
    auto group = *row;
    ScheduleCheck(tx, group, i);
    return {};
  });
}

bool Service::VerifyReturned(const GroupRecord& g, const ReplicaWorkTarget& target, const ReplicaObservation& o) {
  const auto& info = o.info;
  const auto i = target.replica.slot;
  if (o.slot != i || o.creation_epoch != g.chunk.plan.writer_epoch ||
      o.placement_revision != g.chunk.plan.key.placement_revision || info.id != target.replica.unit_chunk_id ||
      info.unique_id != target.replica.unique_id || info.disposition.health != kytestore::ReplicaHealth::Healthy ||
      info.readable_end > info.length)
    return false;
  if (g.state == GroupState::Sealed)
    return info.disposition.phase == kytestore::ChunkPhase::Sealed && info.seal_revision == g.chunk.seal_revision &&
           info.seal_time == g.chunk.seal_time && info.length == BlobValidation::SealedUnitEnd(g.chunk, i) &&
           info.readable_end == info.length;
  const auto expected =
      g.chunk.uaw ? g.chunk.uaw->units.at(i).valid_end : BlobValidation::FormalEnd(g.chunk.plan, g.confirmed);
  if (info.readable_end < expected) return false;
  if (g.freeze_operation_id)
    return info.disposition.phase == kytestore::ChunkPhase::Frozen &&
           info.freeze == kytestore::ChunkFreezeToken{g.chunk.plan.writer_epoch, g.freeze_operation_id};
  return info.disposition.phase == kytestore::ChunkPhase::Unsealed;
}

bool Service::ApplyProbe(Transaction& tx, BlobRecord& b, GroupRecord& g, TaskRecord& task, const ChunkProbe& probe,
                         const PlacementPolicy* placement) {
  auto& work = task.work;
  const auto i = work.target.replica.slot;
  auto issue = std::ranges::find(g.incidents, i, &SlotIncident::slot);
  const auto bit = UINT64_C(1) << i;
  const bool visible = ReplicaHealthPolicy::CanReadSlot(g, i);
  if (!g.RetiringBinding(i) && (g.state != GroupState::Sealed || (g.chunk.eligible_slots & bit)) && probe.observation &&
      VerifyReturned(g, work.target, *probe.observation)) {
    g.observations[i] = *probe.observation;
    g.isolated_slots &= ~bit;
    g.incidents.erase(issue);
    if (visible != ReplicaHealthPolicy::CanReadSlot(g, i)) PublishReplicaRoutes(tx, b, g);
    return true;
  }
  const auto now = tx.NowMicros();
  if (!issue->first_failed_us) {
    issue->first_failed_us = now;
    return false;
  }
  g.isolated_slots |= bit;
  if (visible) PublishReplicaRoutes(tx, b, g);
  if (!g.RetiringBinding(i) && probe.observation &&
      probe.observation->info.unique_id == work.target.replica.unique_id &&
      probe.observation->info.disposition.health != kytestore::ReplicaHealth::Healthy) {
    if (BindObservation(g, work.target.replica.target, *probe.observation).ok()) ScheduleRepair(tx, g, i);
  }
  if (!placement || g.state != GroupState::Sealed || b.deleted ||
      g.chunk.plan.blob_start < b.state.first_valid_offset || now < issue->first_failed_us ||
      now - issue->first_failed_us < options_.missing_chunk_grace_us)
    return false;
  if (!ReplicaHealthPolicy::CanRebuild(g, i)) return false;
  std::vector<std::string_view> occupied;
  for (const auto& r : g.chunk.plan.replicas) occupied.emplace_back(r.target.node_id);
  for (const auto& incident : g.incidents)
    if (incident.spare) occupied.emplace_back(incident.spare->target.node_id);
  if (now < issue->avoid_until_us) occupied.emplace_back(issue->failed_spare_node);
  const auto seed = PlacementPolicy::Seed(b.state.blob, {work.ticket.task_id, work.ticket.claim_generation});
  const auto* disk = placement->Spare(occupied, seed);
  if (!disk && placement->IsOffline(work.target.replica.target.disk_id)) {
    // A disk-only quarantine can use a healthy sibling if a fresh node is unavailable. Drop only the old
    // binding's exclusion; other slots, pending spares and a recently failed spare still exclude their nodes.
    occupied.erase(occupied.begin() + i);
    disk = placement->Spare(occupied, seed);
  }
  if (!disk) return false;
  auto spare = work.target.replica;
  spare.target = {disk->node_id, disk->disk_id};
  spare.endpoint = disk->endpoint;
  spare.unique_id = 0;
  spare.unit_chunk_id = ids_.TakeInTransaction(tx, IdKind::Chunk);
  tx.Put({Table::Physical, spare.unit_chunk_id}, g.chunk.plan.key.chunk_id);
  issue->spare = spare;
  issue->authority = g.Revisions();
  issue->task_id = Enqueue(tx, g, spare, InstallWork{issue->authority, g.chunk.plan.writer_epoch}, g.NextDecision());
  return true;
}

Status Service::AuthorizeInstall(const Call& c, uint64_t id, const kytestore::ChunkServerTarget& disk, uint64_t uid,
                                 const ReplicaRevisions& revisions) {
  if (!id || !uid || !disk.Valid()) return {KYTESTORE_INVALID_ARGUMENT, "invalid staging instance"};
  return Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    const auto* group = tx.Get<uint64_t>({Table::Physical, id});
    if (!group) return {KYTESTORE_NOT_FOUND, "staging unit is no longer reserved"};
    auto g = Group(tx, *group);
    const auto& b = tx.Required<BlobRecord>({Table::Blob, g.blob.low});
    if (g.state == GroupState::Sealed && !b.deleted && g.chunk.plan.blob_start >= b.state.first_valid_offset &&
        g.Revisions().SameTarget(revisions)) {
      for (auto& incident : g.incidents) {
        if (incident.spare && incident.spare->unit_chunk_id == id && incident.spare->target == disk) {
          if (incident.spare->unique_id == uid) return {};
          if (incident.spare->unique_id || g.source_revision != revisions.sources)
            return {KYTESTORE_CONFLICT, "staging UID or eligible sources changed"};
          // One private unit can authorize only one local UID, including across retries.
          incident.spare->unique_id = uid;
          Save(tx, g);
          return {};
        }
      }
    }
    return {KYTESTORE_CONFLICT, "staging decision superseded"};
  });
}

void Service::CancelSpare(Transaction& tx, GroupRecord& g, SlotIncident& issue, bool recheck) {
  if (!issue.spare) return;
  if (issue.spare->unique_id) Enqueue(tx, g, *issue.spare, CleanupWork{}, g.NextDecision());
  tx.Erase({Table::Physical, issue.spare->unit_chunk_id});
  issue.spare.reset();
  if (recheck && g.state == GroupState::Sealed)
    issue.task_id =
        Enqueue(tx, g, g.chunk.plan.replicas[issue.slot], CheckChunkWork{g.chunk.plan.writer_epoch}, g.NextDecision());
}

void Service::CancelInstalls(Transaction& tx, GroupRecord& g) {
  for (auto& issue : g.incidents) CancelSpare(tx, g, issue);
}

void Service::EnqueueBindingCleanup(Transaction& tx, const GroupRecord& g, size_t i, uint64_t revision) {
  CleanupWork cleanup;
  if (!g.chunk.plan.replicas[i].unique_id) cleanup.creation_tag = g.creation_tag;
  if (g.freeze_operation_id) {
    cleanup.final_seal = SealWork{BlobValidation::SealedUnitEnd(g.chunk, i),
                                  g.chunk.seal_time,
                                  {g.chunk.plan.writer_epoch, g.freeze_operation_id}};
    cleanup.seal_revision = g.chunk.seal_revision;
  }
  Enqueue(tx, g, g.chunk.plan.replicas[i], std::move(cleanup), revision);
}

void Service::RetireUnconfirmedBindings(Transaction& tx, const BlobRecord& b) {
  if (!b.last_frozen_group) return;
  auto g = Group(tx, b.last_frozen_group);
  if (g.state != GroupState::Sealed || g.chunk.plan.writer_epoch != b.epoch) return;
  bool changed = false;
  for (const auto& unit : g.chunk.plan.replicas) {
    const auto i = unit.slot;
    const auto bit = UINT64_C(1) << i;
    if ((g.chunk.eligible_slots & bit) || g.RetiringBinding(i)) continue;
    // Seal scheduled an inspection for every excluded voter. Keep its ticket
    // for spare selection, while invalidating any outstanding admission receipt.
    g.isolated_slots |= bit;
    g.repair_revisions[i] = 0;
    g.installation_watches &= ~bit;
    g.delete_revisions[i] = g.NextDecision();
    EnqueueBindingCleanup(tx, g, i, g.delete_revisions[i]);
    changed = true;
  }
  if (changed) Save(tx, g);
}

Status Service::PublishInstall(Transaction& tx, BlobRecord& b, GroupRecord& g, const ReplicaWork& work,
                               const ReplicaObservation* observation) {
  const auto i = work.target.replica.slot;
  auto issue = std::ranges::find(g.incidents, i, &SlotIncident::slot);
  if (!observation || issue == g.incidents.end() || !issue->spare || !issue->spare->unique_id || b.deleted ||
      g.chunk.plan.blob_start < b.state.first_valid_offset ||
      !(observation->info.recovery_flags & KYTESTORE_REPAIR_INSTALLED) ||
      !VerifyReturned(g, {work.target.chunk, *issue->spare}, *observation))
    return {KYTESTORE_CONFLICT, "replacement lacks its authorized verified sealed instance"};
  auto& bound = g.chunk.plan.replicas[i];
  if (!g.RetiringBinding(i)) EnqueueBindingCleanup(tx, g, i, g.NextDecision());
  const auto retired_id = bound.unit_chunk_id;
  bound = *issue->spare;
  g.delete_revisions[i] = 0;
  if (std::none_of(g.chunk.plan.replicas.begin(), g.chunk.plan.replicas.end(),
                   [retired_id](const auto& r) { return r.unit_chunk_id == retired_id; }))
    tx.Erase({Table::Physical, retired_id});
  if (g.chunk.uaw) g.chunk.uaw->units[i].unit = bound;
  g.incidents.erase(issue);
  g.observations[i] = *observation;
  g.durable[i] = true;
  g.repair_revisions[i] = 0;
  const auto bit = UINT64_C(1) << i;
  g.installation_watches &= ~bit;
  g.chunk.eligible_slots |= bit;
  g.isolated_slots &= ~bit;
  // UAW redo embeds the original ChunkKey. Its creation revision stays immutable.
  ++g.binding_revision;
  CancelInstalls(tx, g);
  PublishReplicaRoutes(tx, b, g);
  return {};
}
}  // namespace kyte::meta
