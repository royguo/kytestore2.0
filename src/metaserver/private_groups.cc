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

// A refill checkpoints the confirmed prefix privately. Only the current window's receipts cross the wire.
// The last group's actual length determines the next absolute start, including after early UAW redo rotation.
Status Service::StagePrivate(Transaction& tx, BlobRecord& b, const WriterProgress& w) {
  if (!b.private_writer || !w.unpublished || b.staged > b.grants.size())
    return {KYTESTORE_CONFLICT, "missing private grant or owner"};
  const auto& evidence = *w.unpublished;
  const size_t count = evidence.completed.size() + (w.tail && w.tail->confirmed_length ? 1 : 0);
  if (evidence.started > b.grants.size() - b.staged || count > evidence.started || evidence.started - count > 1 ||
      count > GroupGrant::kMaxWindow)
    return {KYTESTORE_CONFLICT, "invalid dispatched or confirmed private prefix"};
  uint64_t at = b.ConfirmedEnd();
  size_t i = 0;
  while (i < count) {
    auto groups = tx.ReadGroups(std::span(b.grants).subspan(b.staged, std::min(kGrantSqlBatch, count - i)));
    for (auto& g : groups) {
      const auto& tail = i < evidence.completed.size() ? evidence.completed[i] : *w.tail;
      auto& p = g.chunk.plan;
      if (g.state != GroupState::Prepared || p.writer_epoch != b.epoch || p.key != tail.key || !tail.confirmed_length ||
          at > b.state.CapacityEnd() || tail.confirmed_length > b.state.CapacityEnd() - at)
        return {KYTESTORE_CONFLICT, "private receipts do not identify the next authorized group"};
      p.blob_start = at;
      p.capacity_bytes = std::min(p.capacity_bytes, b.state.CapacityEnd() - at);
      auto s = Progress(g, tail);
      if (!s.ok()) return s;
      ++i;
      ++b.staged;
      at += tail.confirmed_length;
    }
    tx.SaveGroups(std::move(groups));
    b.staged_end = at;
  }
  return {};
}

Status Service::RefillGroups(const Mutation& m, const WriterProgress& w, const std::optional<ChunkKey>& last,
                             GroupGrant& out) {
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
        s = StagePrivate(tx, b, w);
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
        // This estimate sizes the read-only preflight. StagePrivate independently checks all receipts and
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
void Service::SealStaged(Transaction& tx, BlobRecord& b) {
  // Each SQL statement covers a bounded set of groups. All pages share the enclosing publication transaction.
  auto pending = std::span<const uint64_t>(b.grants).first(b.staged);
  while (!pending.empty()) {
    const auto n = std::min(pending.size(), kGrantSqlBatch);
    auto groups = tx.ReadGroups(pending.first(n));
    const size_t slots = groups.front().chunk.plan.replicas.size();
    uint64_t first_task = ids_.TakeInTransaction(tx, IdKind::Task, n * slots);
    StorePage rows;
    rows.reserve(n * (4 * slots + 1));
    for (auto& g : groups) {
      if (g.state != GroupState::Prepared || !g.confirmed || g.chunk.plan.blob_start != b.state.sealed_prefix_end ||
          g.chunk.plan.replicas.size() != slots || g.chunk.plan.writer_epoch != b.epoch)
        throw StoreFailure{{KYTESTORE_CORRUPTION, "noncontiguous staged group"}};
      g.MarkSealed(g.confirmed, tx.NowMicros());
      AppendBindings(rows, g);
      AppendHealthySeals(tx, g, first_task, rows);
      first_task += slots;
      rows.emplace_back(StoreKey{Table::Mapping, b.state.blob.low, g.chunk.plan.blob_start}, g.chunk.plan.key.chunk_id);
      b.state.sealed_prefix_end += g.confirmed;
    }
    tx.InsertNew(std::move(rows));
    tx.SaveGroups(std::move(groups));
    pending = pending.subspan(n);
  }
  b.grants.erase(b.grants.begin(), b.grants.begin() + b.staged);
  b.staged = 0;
  b.staged_end = 0;
}

void Service::RetireGrants(Transaction& tx, BlobRecord& b, size_t started) {
  for (size_t i = 0; i < b.grants.size(); ++i) {
    const auto id = b.grants[i];
    if (i < started) {
      auto g = Group(tx, id);
      MaterializeBindings(tx, g);
      Retire(tx, g);
    } else {
      // The owner closed after draining Create and supplied its dispatch watermark. This ID stays burned.
      tx.Erase({Table::Group, id}, {b.state.blob.low, id});
    }
  }
  b.grants.clear();
}

Status Service::PublishPrivate(Transaction& tx, BlobRecord& b, const WriterProgress& w, bool closing,
                               uint64_t flushed_slots, uint64_t end) {
  if (w.outcome_unknown) return {KYTESTORE_OUTCOME_UNKNOWN, "private write requires fencing"};
  const size_t staged_before = b.staged;
  auto s = StagePrivate(tx, b, w);
  if (!s.ok()) return s;
  const size_t unconfirmed = w.unpublished->started - (b.staged - staged_before);
  const auto previous = b.state.sealed_prefix_end;
  SealStaged(tx, b);
  if (closing) {
    RetireGrants(tx, b, unconfirmed);
    ReleaseWriter(tx, b);
  } else {
    const auto required = b.state.sealed_prefix_end > previous
                              ? protocol::ReadSources::Mask(
                                    BlobValidation::Slots(b.state.replica_type, b.state.ec, b.state.replica_count))
                              : 0;
    if (end != b.state.sealed_prefix_end || flushed_slots != required)
      return {KYTESTORE_CONFLICT, "barrier lacks complete private group flushes"};
    if (!DurableThrough(tx, b, previous)) return {KYTESTORE_BUSY, "waiting for earlier physical seals"};
    if (unconfirmed) {
      // SDK has drained this Create and attests that no payload was accepted. Keep later unused grants for Append.
      auto empty = Group(tx, b.grants.front());
      MaterializeBindings(tx, empty);
      Retire(tx, empty);
      b.grants.erase(b.grants.begin());
    }
    b.state.synced_end = end;
  }
  if (closing || previous != b.state.sealed_prefix_end) ++b.state.map_version;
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
