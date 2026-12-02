#include "kyte/meta/blob_validation.h"
#include "kyte/meta/service.h"
#include "kyte/protocol/read_sources.h"

namespace kyte::meta {
Status Service::PlaceWindow(const Mutation& m, BlobId id, const PlacementInputs& inputs,
                            const v2::local::IoDeadline& deadline, PlacementWindow& window) {
  if (!inputs.slots || !window.size.placements) return {};
  auto count = window.size.placements;
  if (window.ids.remaining) {
    if (window.ids.remaining % inputs.id_count) return {KYTESTORE_CORRUPTION, "partial reserved Group ID span"};
    count = static_cast<uint32_t>(std::min<uint64_t>(count, window.ids.remaining / inputs.id_count));
  }
  auto call = m.call;
  call.timeout_us = deadline.Remaining();
  if (!call.timeout_us) return {KYTESTORE_DEADLINE_EXCEEDED, "private placement budget expired"};
  std::shared_ptr<const PlacementPolicy> policy;
  auto s = placement_.Get(call, inputs.slots, policy);
  if (!s.ok()) return s;
  window.plans.resize(count);
  for (size_t i = 0; i < count; ++i) {
    auto seed = m.operation_id;
    seed.low += i;
    s = inputs.Select(*policy, id, seed, window.plans[i].disks);
    if (!s.ok()) return s;
  }
  // Reserve numbers for the whole estimate once. Only this page receives actual disk assignments. An
  // uncommitted decision can burn numbers, but no SDK can use them until the Blob transaction commits.
  if (!window.ids.remaining) {
    const auto needed = window.size.groups * inputs.id_count;
    uint64_t first = 0;
    s = ids_.WaitNext(IdKind::Chunk, needed, deadline, first);
    if (!s.ok()) return s;
    window.ids = {first + (needed - 1), needed};
  }
  for (auto& plan : window.plans) plan.first_id = window.ids.Take(inputs.id_count);
  return {};
}

GroupGrant Service::Grant(Transaction& tx, BlobRecord& b, const PlacementWindow& window,
                          std::optional<ChunkKey> previous) {
  GroupGrant result;
  StorePage rows;
  uint64_t remaining = b.state.CapacityEnd() - b.ConfirmedEnd();
  b.reserved_chunk_ids = window.ids.remaining ? window.ids : IdRange{};
  result.groups.reserve(window.plans.size());
  for (const auto& placement : window.plans) {
    if (!remaining) break;
    auto group = Allocate(tx, b, placement, previous, &rows);
    previous = group.plan.key;
    remaining -= std::min(remaining, group.plan.capacity_bytes);
    result.groups.push_back(std::move(group));
    if (rows.size() == kGrantSqlBatch) {
      tx.InsertNew(std::move(rows));
      rows.clear();
    }
  }
  if (!rows.empty()) tx.InsertNew(std::move(rows));
  return result;
}

void Service::AppendBindings(StorePage& rows, const GroupRecord& g) {
  const auto& plan = g.chunk.plan;
  for (const auto& slot : plan.replicas)
    if (slot.slot == 0 || BlobValidation::IsEc(plan.replica_type))
      rows.emplace_back(StoreKey{Table::Physical, slot.unit_chunk_id}, plan.key.chunk_id);
}
void Service::MaterializeBindings(Transaction& tx, const GroupRecord& g) {
  StorePage rows;
  AppendBindings(rows, g);
  tx.InsertNew(std::move(rows));
}

Status Service::ApplyPrivateGroups(Transaction& tx, BlobRecord& b, PrivateGroupUpdate update,
                                   const WriterProgress* writer, std::vector<GroupSealNotice>* notices) {
  if (b.staged > b.grants.size()) throw StoreFailure{{KYTESTORE_CORRUPTION, "staged prefix exceeds private grants"}};
  if (!b.private_writer || (writer && !writer->unpublished)) return {KYTESTORE_CONFLICT, "missing private grant"};
  const size_t fresh = writer ? writer->PublishablePrivateGroups() : 0;
  if (writer) {
    // An uncertain writer cannot attest which remaining Creates reached a CS. Its suffix goes through fencing.
    const size_t started = writer->outcome_unknown ? fresh : writer->unpublished->started;
    if (started > b.grants.size() - b.staged || fresh > started || started - fresh > 1 ||
        fresh > GroupGrant::kMaxWindow)
      return {KYTESTORE_CONFLICT, "invalid dispatched or confirmed private prefix"};
  }
  // A refill only stages new receipts. A barrier also publishes earlier refills. Pack both parts into the
  // same ordered batches so each Group is locked, decoded and saved once in this decision. With no writer,
  // takeover can publish only the prefix already confirmed by a refill.
  const bool publish = update != PrivateGroupUpdate::Stage;
  const bool keep_tail = update == PrivateGroupUpdate::Sync && writer->tail && writer->tail->confirmed_length;
  // A visible private tail remains the first grant until its writer rotates or closes. Its published prefix
  // cannot disappear when a caller omits receipts. A takeover instead fences the persisted active Group.
  if (writer && !writer->outcome_unknown && b.active && !b.staged && !fresh)
    return {KYTESTORE_CONFLICT, "writer omitted the published private tail"};
  const size_t staged = b.staged;
  const size_t end = staged + fresh;
  uint64_t at = b.ConfirmedEnd();
  for (size_t first = publish ? 0 : staged; first < end;) {
    const size_t count = std::min(kGrantSqlBatch, end - first);
    auto groups = tx.ReadGroups(std::span(b.grants).subspan(first, count));
    for (size_t i = std::max(first, staged); i < first + count; ++i) {
      const size_t index = i - staged;
      const auto& completed = writer->unpublished->completed;
      const auto& tail = index < completed.size() ? completed[index] : *writer->tail;
      auto& g = groups[i - first];
      auto& p = g.chunk.plan;
      const bool active_head = i == 0 && b.active && b.active == p.key.chunk_id && g.state == GroupState::Active;
      if ((!active_head && g.state != GroupState::Prepared) || p.writer_epoch != b.epoch || p.key != tail.key ||
          !tail.confirmed_length || at > b.state.CapacityEnd() || tail.confirmed_length > b.state.CapacityEnd() - at)
        return {KYTESTORE_CONFLICT, "private receipts do not identify the next authorized group"};
      p.blob_start = at;
      p.capacity_bytes = std::min(p.capacity_bytes, b.state.CapacityEnd() - at);
      if (!publish && active_head && tail.confirmed_length > g.confirmed) {
        // Refill can stage the suffix of a visible Group. Readers still need the last published EOF and UAW proof.
        auto pending = g;
        if (auto s = Progress(pending, tail); !s.ok()) return s;
        g.staged_progress = tail;
      } else if (auto s = Progress(g, tail); !s.ok())
        return s;
      at += tail.confirmed_length;
    }
    if (publish) {
      const bool active_tail = keep_tail && first + count == end;
      auto finished = std::span(groups).first(count - active_tail);
      if (!finished.empty() && finished.front().state == GroupState::Active) {
        auto& old = finished.front();
        if (b.active != old.chunk.plan.key.chunk_id)
          throw StoreFailure{{KYTESTORE_CORRUPTION, "private tail lost its active binding"}};
        if (old.staged_progress) {
          if (auto s = Progress(old, *old.staged_progress); !s.ok()) return s;
          old.staged_progress.reset();
        }
        FinalizeActiveGroup(tx, b, old, old.confirmed, notices);
        finished = finished.subspan(1);
      }
      if (!finished.empty()) SealPrivateBatch(tx, b, finished, notices);
      if (active_tail) {
        auto& tail = groups.back();
        if (tail.state == GroupState::Prepared) MaterializeBindings(tx, tail);
        tail.state = GroupState::Active;
        b.active = tail.chunk.plan.key.chunk_id;
      }
    }
    tx.SaveGroups(std::move(groups));
    first += count;
  }
  if (publish) {
    const auto tail_length = keep_tail ? writer->tail->confirmed_length : 0;
    if (b.state.sealed_prefix_end > at || at - b.state.sealed_prefix_end != tail_length)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "staged EOF differs from map"}};
    b.grants.erase(b.grants.begin(), b.grants.begin() + (end - keep_tail));
    b.staged = 0;
    b.staged_end = 0;
  } else if (fresh) {
    b.staged = end;
    b.staged_end = at;
  }
  return {};
}

Status Service::RefillGroups(const Mutation& m, const WriterProgress& w, const std::optional<ChunkKey>& last,
                             GroupGrant& out) {
  if (auto status = ValidateCall(m.call); !status.ok()) return status;
  if (auto status = creation_.Load(store_, m.call); !status.ok()) return status;
  const auto id = w.position.owner.blob;
  const v2::local::IoDeadline deadline(m.call.timeout_us);
  PlacementInputs inputs;
  PlacementWindow window;
  return Decide(
      m, MutationMethod::RefillGroups, id.low, Arguments().Add(w).Add(last), out,
      [&](Transaction& tx, Change& change) -> Status {
        BlobRecord b;
        auto s = WriterCheck(tx, w.position, b);
        if (!s.ok()) return s;
        if (w.outcome_unknown || !b.private_writer ||
            (b.grants.empty() ? last.has_value() : !last || Group(tx, b.grants.back()).chunk.plan.key != *last))
          return {KYTESTORE_CONFLICT, "private grant cursor changed"};
        s = ApplyPrivateGroups(tx, b, PrivateGroupUpdate::Stage, &w);
        if (!s.ok()) return s;
        if (b.staged != b.grants.size()) return {KYTESTORE_CONFLICT, "unconsumed private grant"};
        change.value = Grant(tx, b, window, last ? last : Predecessor(tx, b));
        Save(tx, b);
        return {};
      },
      [&] { return PlaceWindow(m, id, inputs, deadline, window); },
      [&](Transaction& tx) -> Status {
        BlobRecord b;
        auto s = WriterCheck(tx, w.position, b);
        if (!s.ok()) return s;
        if (!b.private_writer || !w.unpublished) return {KYTESTORE_CONFLICT, "missing private grant"};
        // This estimate sizes the read-only preflight. The writer transaction checks all receipts and
        // their order in the transaction before any new placement or EOF can be recorded.
        auto end = b.ConfirmedEnd();
        const auto add = [&](uint64_t bytes) {
          if (end > b.state.CapacityEnd() || bytes > b.state.CapacityEnd() - end) return false;
          end += bytes;
          return true;
        };
        for (const auto& finished : w.unpublished->completed)
          if (!add(finished.confirmed_length)) return {KYTESTORE_CONFLICT, "private receipt exceeds capacity"};
        if (w.tail && !add(w.tail->confirmed_length)) return {KYTESTORE_CONFLICT, "private tail exceeds capacity"};
        window.ids = b.reserved_chunk_ids;
        window.size = GroupGrantPolicy::Plan(b.state, b.expected_blob_size_bytes, end, options_.unit_capacity,
                                             std::max(1U, options_.writer_group_window));
        return window.size.placements ? ReadPlacement(tx, b, inputs) : Status{};
      });
}

Status Service::ReplaceGrant(const Mutation& m, const PrepareChunkGroupRequest& r, PreparedChunkGroup& out) {
  if (!r.replace_candidate || !r.failed_create_slots) return {KYTESTORE_INVALID_ARGUMENT, "missing failed Create"};
  const auto id = r.position.owner.blob;
  const v2::local::IoDeadline deadline(m.call.timeout_us);
  PlacementInputs inputs;
  GroupPlacement placement;
  Arguments args;
  args.Add(r.position).Add(r.predecessor).Add(r.replace_candidate).Add(r.failed_create_slots).Add(r.private_grant);
  auto check = [&](Transaction& tx, BlobRecord& b) -> Status {
    auto s = WriterCheck(tx, r.position, b);
    if (!s.ok()) return s;
    if (!b.private_writer || b.staged > b.grants.size() ||
        std::find(b.grants.begin() + b.staged, b.grants.end(), r.replace_candidate->chunk_id) == b.grants.end())
      return {KYTESTORE_CONFLICT, "failed Create is outside this private window"};
    const auto& old = tx.Required<GroupRecord>({Table::Group, r.replace_candidate->chunk_id});
    if (old.chunk.plan.key != *r.replace_candidate || old.confirmed || old.state != GroupState::Prepared ||
        (old.chunk.plan.replicas.size() < 64 && (r.failed_create_slots >> old.chunk.plan.replicas.size())))
      return {KYTESTORE_CONFLICT, "failed private placement has changed"};
    return {};
  };
  return Decide(
      m, MutationMethod::PrepareChunkGroup, id.low, args, out,
      [&](Transaction& tx, Change& change) -> Status {
        BlobRecord b;
        auto s = check(tx, b);
        if (!s.ok()) return s;
        const size_t index =
            std::find(b.grants.begin(), b.grants.end(), r.replace_candidate->chunk_id) - b.grants.begin();
        const auto previous = index ? std::optional{Group(tx, b.grants[index - 1]).chunk.plan.key} : Predecessor(tx, b);
        auto old = Group(tx, b.grants[index]);
        MaterializeBindings(tx, old);
        Retire(tx, old);
        StorePage rows;
        change.value = Allocate(tx, b, placement, previous, &rows, old.chunk.plan.key.index);
        tx.InsertNew(std::move(rows));
        b.grants[index] = b.grants.back();
        b.grants.pop_back();
        Save(tx, b);
        return {};
      },
      [&] { return Place(m, id, inputs, deadline, placement); },
      [&](Transaction& tx) {
        BlobRecord b;
        auto s = check(tx, b);
        return s.ok() ? ReadPlacement(tx, b, inputs, r.replace_candidate, r.failed_create_slots) : s;
      });
}
void Service::SealPrivateBatch(Transaction& tx, BlobRecord& b, std::span<GroupRecord> groups,
                               std::vector<GroupSealNotice>* notices) {
  const size_t slots = groups.front().chunk.plan.replicas.size();
  uint64_t first_task = ids_.TakeInTransaction(tx, IdKind::Task, groups.size() * slots);
  StorePage rows;
  rows.reserve(groups.size() * (4 * slots + 1));
  for (auto& g : groups) {
    if (g.state != GroupState::Prepared || !g.confirmed || g.chunk.plan.blob_start != b.state.sealed_prefix_end ||
        g.chunk.plan.replicas.size() != slots || g.chunk.plan.writer_epoch != b.epoch)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "noncontiguous staged group"}};
    g.MarkSealed(g.confirmed, tx.NowMicros());
    AppendBindings(rows, g);
    AppendHealthySeals(tx, g, first_task, rows, notices);
    first_task += slots;
    rows.emplace_back(StoreKey{Table::Mapping, b.state.blob.low, g.chunk.plan.blob_start}, g.chunk.plan.key.chunk_id);
    b.state.sealed_prefix_end += g.confirmed;
  }
  tx.InsertNew(std::move(rows));
}

void Service::RetireGrants(Transaction& tx, BlobRecord& b, size_t started) {
  std::vector<StoreKey> unused;
  if (started < b.grants.size()) unused.reserve(b.grants.size() - started);
  for (size_t i = 0; i < b.grants.size(); ++i) {
    const auto id = b.grants[i];
    if (i < started) {
      auto g = Group(tx, id);
      MaterializeBindings(tx, g);
      Retire(tx, g);
    } else {
      // Only the suffix past the owner's drained Create watermark was never dispatched. Its IDs stay burned.
      unused.push_back({Table::Group, id});
    }
  }
  tx.EraseGroupKeys(unused, b.state.blob.low);
  b.grants.clear();
}

Status Service::PublishPrivate(Transaction& tx, BlobRecord& b, const WriterProgress& w, bool closing, uint64_t end,
                               std::vector<GroupSealNotice>* notices) {
  if (w.outcome_unknown) return {KYTESTORE_OUTCOME_UNKNOWN, "private write requires fencing"};
  const auto previous = b.state.sealed_prefix_end;
  auto s = ApplyPrivateGroups(tx, b, closing ? PrivateGroupUpdate::Publish : PrivateGroupUpdate::Sync, &w, notices);
  if (!s.ok()) return s;
  const size_t unconfirmed = w.unpublished->started - w.PublishablePrivateGroups();
  if (closing) {
    RetireGrants(tx, b, unconfirmed);
    ReleaseWriter(tx, b);
  } else {
    const uint64_t tail_length = w.tail ? w.tail->confirmed_length : 0;
    if (end < b.state.sealed_prefix_end || end - b.state.sealed_prefix_end != tail_length)
      return {KYTESTORE_CONFLICT, "Sync does not match the confirmed private prefix"};
    if (unconfirmed) {
      if (b.active) return {KYTESTORE_CONFLICT, "unconfirmed grant follows the active tail"};
      // SDK has drained this Create and attests that no payload was accepted. Keep later unused grants for Append.
      auto empty = Group(tx, b.grants.front());
      MaterializeBindings(tx, empty);
      Retire(tx, empty);
      b.grants.erase(b.grants.begin());
    }
    b.state.published_end = end;
  }
  if (closing || previous != b.state.sealed_prefix_end || (w.tail && w.tail->confirmed_length)) ++b.state.map_version;
  Save(tx, b);
  return {};
}
void Service::FenceNextGrant(Transaction& tx, BlobRecord& b) {
  auto g = Group(tx, b.grants.front());
  if (g.state != GroupState::Prepared || g.chunk.plan.writer_epoch != b.epoch)
    throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid private recovery cursor"}};
  auto& p = g.chunk.plan;
  p.blob_start = b.state.sealed_prefix_end;
  p.capacity_bytes = std::min(p.capacity_bytes, b.state.CapacityEnd() - p.blob_start);
  if (p.replica_type == ReplicaType::EcUaw && !g.chunk.uaw) {
    auto& proof = g.chunk.uaw.emplace();
    for (const auto& slot : p.replicas) proof.units.push_back({p.key, slot, p.writer_epoch});
  }
  g.state = GroupState::Active;
  MaterializeBindings(tx, g);
  b.active = p.key.chunk_id;
  b.grants.erase(b.grants.begin());
  Save(tx, g);
}

bool Service::AdvancePrivateFence(Transaction& tx, BlobRecord& b, uint64_t end) {
  if (!b.private_writer || b.deleted || b.grants.empty() || !b.active) return false;
  if (end == b.state.sealed_prefix_end) {
    // The SDK starts groups strictly in order and never advances past an empty Group. The current Group
    // still takes the conditional cleanup path because an earlier Create may arrive after inspection.
    RetireGrants(tx, b, 0);
    return false;
  }
  Seal(tx, b, end - b.state.sealed_prefix_end);
  ++b.state.map_version;
  b.recovering = false;
  BeginFence(tx, b);
  return true;
}
}  // namespace kyte::meta
