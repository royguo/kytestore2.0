#include "kyte/meta/service.h"
#include "kyte/meta/blob_validation.h"
#include "kyte/meta/frozen_quorum.h"
#include <algorithm>

namespace kyte::meta {
void Service::Retire(Transaction& tx, GroupRecord& g) {
  if (g.state == GroupState::Retired)
    return;
  const bool frozen_tail = g.freeze_operation_id && g.state == GroupState::Active;
  g.state = GroupState::Retired;
  CancelInstalls(tx, g);
  g.incidents.clear();
  const auto revision = Next(tx, "decision");
  if (frozen_tail) {
    g.chunk.seal_revision = revision;
    g.chunk.seal_time = tx.NowMicros();
    g.chunk.seal_length = 0;
    g.chunk.uaw.reset();
  }
  for (const auto& slot : g.chunk.plan.replicas) {
    const auto i = slot.slot;
    if (g.delete_revisions[i]) continue;  // An existing UID-bound cleanup survives retirement.
    if (!slot.unique_id) {
      g.delete_revisions[i] = revision;
      Enqueue(tx, g, slot, DeleteWork{g.creation_tag}, revision);
      continue;
    }
    g.delete_revisions[i] = revision;
    if (g.freeze_operation_id && !g.durable[i]) {
      // The old unit may be frozen, still writable, or already absent. One
      // UID-bound inspection can finish cleanup in each of those states.
      EnqueueBindingCleanup(tx, g, i, revision);
    } else {
      Enqueue(tx, g, slot, DeleteWork{}, revision);
    }
  }
  g.verify_task = 0;
  g.verified_tail.reset();
  g.seal_digest.reset();
  g.previous_redo_end.reset();
  g.fences.clear();
  g.fence_tasks.clear();
  Save(tx, g);
}
void Service::DropCandidate(Transaction& tx, BlobRecord& b) {
  if (b.prepared) {
    auto g = Group(tx, b.prepared);
    Retire(tx, g);
    b.prepared = 0;
  }
}
void Service::ReclaimPrefix(Transaction& tx, size_t group_limit) {
  // A released prefix never becomes writable again. Coalesce front truncations
  // per Blob and detach a bounded number of mappings in each maintenance turn.
  const auto jobs = tx.Range({Table::Reclaim}, {Table::Reclaim, UINT64_MAX}, 1);
  if (jobs.empty())
    return;
  const auto& [job, row] = jobs.front();
  const auto end = std::get<uint64_t>(row);
  auto mappings = tx.Range({Table::Mapping, job.owner}, {Table::Mapping, job.owner, end - 1}, group_limit);
  for (const auto& [key, value] : mappings) {
    auto g = Group(tx, std::get<uint64_t>(value));
    Retire(tx, g);
    tx.Erase(key);
  }
  if (mappings.size() < group_limit)
    tx.Erase(job);
}
void Service::Seal(Transaction& tx, BlobRecord& b, uint64_t mapped) {
  auto g = Group(tx, b.active);
  if (g.freeze_operation_id) b.last_frozen_group = b.active;
  b.active = 0;
  b.state.sealed_prefix_end = g.chunk.plan.blob_start + mapped;
  if (!mapped) {
    Retire(tx, g);
    return;
  }
  g.state = GroupState::Sealed;
  g.chunk.mapped_length = mapped;
  g.chunk.seal_length = g.confirmed;
  g.chunk.seal_revision = Next(tx, "decision");
  g.chunk.seal_time = tx.NowMicros();
  for (const auto& slot : g.chunk.plan.replicas) {
    SealWork seal{BlobValidation::SealedUnitEnd(g.chunk, slot.slot), g.chunk.seal_time,
                  g.freeze_operation_id ? kytestore::ChunkFreezeToken{g.chunk.plan.writer_epoch, g.freeze_operation_id}
                                        : kytestore::ChunkFreezeToken{}};
    if (g.freeze_operation_id && !(g.chunk.eligible_slots & (UINT64_C(1) << slot.slot))) {
      seal.admit = true;
      seal.proof = g.seal_digest;
      if (g.verified_tail) {
        const auto& p = g.chunk.plan;
        const auto& cut = *g.chunk.uaw;
        if (slot.role == UnitRole::Data && seal.seal_length > cut.parity_prefix / p.ec.data_units)
          seal.proof = FrozenRange{cut.parity_prefix / p.ec.data_units, g.verified_tail->hashes.at(slot.ordinal)};
        if (slot.role == UnitRole::Redo) {
          seal.redo = ReadTail::From(0, p, cut);
          seal.layout = p.ec;
          seal.proof = FrozenRange{cut.redo_window_start, g.verified_tail->hashes.at(p.ec.data_units + slot.ordinal)};
        }
      }
      const auto& fence = tx.Required<TaskRecord>({Table::Work, g.fence_tasks[slot.slot]});
      ScheduleCheck(tx, g, slot.slot, fence.target_failed_since_us);
    }
    Enqueue(tx, g, slot, std::move(seal), g.chunk.seal_revision);
    // An observation from the active writer becomes actionable at the seal decision.
    ScheduleRepair(tx, g, slot.slot);
  }
  g.verify_task = 0;
  g.verified_tail.reset();
  g.seal_digest.reset();
  g.previous_redo_end.reset();
  g.fences.clear();
  g.fence_tasks.clear();
  tx.Put({Table::Mapping, b.state.blob.low, g.chunk.plan.blob_start}, g.chunk.plan.key.chunk_id);
  Save(tx, g);
}
Status Service::RecordChunkTrim(const Mutation& m, uint64_t id, uint64_t revision,
                                std::span<const DiscardedPages> ranges, TrimDecision& out) {
  if (ranges.empty() || ranges.size() > 1024) {
    out = {};
    return {KYTESTORE_INVALID_ARGUMENT, "invalid trim batch"};
  }
  // Chunk IDs and Blob IDs have separate domains. Trim operations use the cluster operation scope.
  return Decide(m, MutationMethod::RecordChunkTrim, 0, Arguments().Add(id).Add(revision).Add(ranges), out,
                [&](Transaction& tx, Change& change) -> Status {
                  const auto* row = tx.Get<GroupRecord>({Table::Group, id});
                  if (!row || row->state == GroupState::Retired)
                    return {KYTESTORE_NOT_FOUND, "unknown retained chunk"};
                  auto g = *row;
                  if (g.state != GroupState::Sealed || revision != g.chunk.seal_revision)
                    return {KYTESTORE_CONFLICT, "seal decision changed"};
                  BlobRecord b;
                  auto s = Load(tx, g.blob, b);
                  if (!s.ok())
                    return s;
                  const auto limit = DiscardedPages::InteriorPages(g.chunk.seal_length);
                  auto combined = g.chunk.trim.ranges;
                  for (auto r : ranges) {
                    if (!r.count || r.first >= limit || r.count > limit - r.first)
                      return {KYTESTORE_OUT_OF_RANGE, "trim exceeds sealed interior"};
                    combined.push_back(r);
                  }
                  std::sort(combined.begin(), combined.end(), [](auto a, auto z) { return a.first < z.first; });
                  std::vector<DiscardedPages> merged;
                  for (auto r : combined) {
                    if (merged.empty() || r.first > merged.back().first + merged.back().count)
                      merged.push_back(r);
                    else
                      merged.back().count = std::max(merged.back().count, r.first + r.count - merged.back().first);
                  }
                  if (merged.size() > 1024)
                    return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "too many disjoint trim ranges"};
                  if (merged != g.chunk.trim.ranges) {
                    g.chunk.trim = {Next(tx, "decision"), std::move(merged)};
                    CancelInstalls(tx, g);
                    ++b.state.map_version;
                    for (const auto& r : g.chunk.plan.replicas) {
                      // UAW parity and redo may still cover retained bytes. Physical discard is best effort.
                      if (r.role == UnitRole::Replica)
                        Enqueue(tx, g, r, g.chunk.trim, g.chunk.trim.revision);
                      g.repair_revisions[r.slot] = 0;
                      ScheduleRepair(tx, g, r.slot);
                    }
                    Save(tx, g);
                    Save(tx, b);
                  }
                  change.value = g.chunk.trim;
                  return {};
                });
}

void Service::ReleaseWriter(Transaction& tx, BlobRecord& b) {
  tx.Erase({Table::OwnerBlob, b.owner, b.state.blob.low});
  b.owner = 0;
  b.recovering = false;
}
void Service::BeginFence(Transaction& tx, BlobRecord& b) {
  if (b.recovering)
    return;
  if (!b.active) {
    DropCandidate(tx, b);
    ReleaseWriter(tx, b);
  } else {
    b.recovering = true;
    auto g = Group(tx, b.active);
    g.freeze_operation_id = Next(tx, "decision");
    g.fences.resize(g.chunk.plan.replicas.size());
    g.fence_tasks.resize(g.fences.size());
    FenceWork fence{b.epoch, g.freeze_operation_id, g.chunk.plan.ec};
    if (g.chunk.plan.replica_count > 1) fence.digest_from = g.confirmed;
    // A known isolated disk keeps its inspection backoff. Reachable voters get
    // the first physical tickets, including when several MS workers claim concurrently.
    for (bool isolated : {false, true}) {
      for (const auto& slot : g.chunk.plan.replicas) {
        if (bool(g.isolated_slots & (UINT64_C(1) << slot.slot)) != isolated) continue;
        uint64_t due = 0;
        if (isolated) {
          auto issue = std::ranges::find(g.incidents, slot.slot, &SlotIncident::slot);
          if (issue != g.incidents.end()) due = tx.Required<TaskRecord>({Table::Work, issue->task_id}).expires;
        }
        g.fence_tasks[slot.slot] = Enqueue(tx, g, slot, fence, g.freeze_operation_id, due);
      }
    }
    Save(tx, g);
  }
  Save(tx, b);
}
bool Service::Fenced(Transaction& tx, BlobRecord& b, bool discard, uint64_t& end) {
  if (!b.active) {
    end = b.state.sealed_prefix_end;
    return true;
  }
  auto g = Group(tx, b.active);
  const auto& p = g.chunk.plan;
  if (!g.freeze_operation_id || p.writer_epoch != b.epoch || g.fences.size() != p.replicas.size() ||
      g.fence_tasks.size() != g.fences.size())
    throw StoreFailure{{KYTESTORE_CORRUPTION, "missing active writer recovery tickets"}};
  const bool complete = std::ranges::all_of(g.fences, [](const auto& f) { return f.has_value(); });
  if (discard) return complete;
  if (p.replica_type == ReplicaType::EcUaw) {
    if (!RecoverUaw(tx, g)) return false;
  } else {
    uint64_t candidate = 0, eligible = 0;
    Digest digest{};
    bool ready;
    if (p.replica_type == ReplicaType::EcAw) {
      ready = FrozenQuorum::Stripes(g, candidate, eligible);
      if (ready) candidate *= p.ec.stripe_size_bytes;
    } else {
      ready = FrozenQuorum::Replicas(g, candidate, eligible, digest);
    }
    if (!ready || candidate < g.confirmed) {
      if (complete)
        for (size_t i = 0; i < g.fences.size(); ++i) RecheckFence(tx, g, i, 0, true);
      return false;
    }
    if (p.replica_count > 1 && candidate > g.confirmed)
      g.seal_digest = FrozenRange{g.confirmed, digest};
    g.confirmed = candidate;
    g.chunk.eligible_slots = eligible;
  }
  end = p.blob_start + g.confirmed;
  Save(tx, g);
  return true;
}
void Service::FinishRecovery(Transaction& tx, BlobRecord& b) {
  if (b.pending) {
    FinishPending(tx, b);
    return;
  }
  if (!b.recovering)
    return;
  uint64_t end;
  if (!Fenced(tx, b, false, end))
    return;
  if (b.active)
    Seal(tx, b, end - b.state.sealed_prefix_end);
  DropCandidate(tx, b);
  ReleaseWriter(tx, b);
  ++b.state.map_version;
  Save(tx, b);
}
bool Service::DurableThrough(Transaction& tx, const BlobRecord& b, uint64_t end) {
  auto start = std::max(b.state.synced_end, b.state.first_valid_offset);
  if (start >= end)
    return true;
  auto floor = tx.Range({Table::Mapping, b.state.blob.low}, {Table::Mapping, b.state.blob.low, start}, 1, true);
  if (floor.empty())
    return false;
  for (const auto& [key, row] :
       tx.Range(floor.front().first, {Table::Mapping, b.state.blob.low, end - 1}, SIZE_MAX)) {
    auto g = Group(tx, std::get<uint64_t>(row));
    if (key.index > start || !std::all_of(g.durable.begin(), g.durable.end(), [](bool value) { return value; }))
      return false;
    start = key.index + g.chunk.mapped_length;
  }
  return start >= end;
}
void Service::Cut(Transaction& tx, BlobRecord& b, uint64_t end) {
  // Shortening a visible sealed extent preserves its original physical seal decision.
  const uint64_t id = b.state.blob.low;
  auto prior = tx.Range({Table::Mapping, id}, {Table::Mapping, id, end}, 1, true);
  if (!prior.empty() && prior.front().first.index < end) {
    auto g = Group(tx, std::get<uint64_t>(prior.front().second));
    if (g.chunk.mapped_length > end - g.chunk.plan.blob_start) {
      g.chunk.mapped_length = end - g.chunk.plan.blob_start;
      Save(tx, g);
    }
  }
  for (const auto& [key, row] : tx.Range({Table::Mapping, id, end}, {Table::Mapping, id, UINT64_MAX}, SIZE_MAX)) {
    auto g = Group(tx, std::get<uint64_t>(row));
    Retire(tx, g);
    tx.Erase(key);
  }
  b.state.sealed_prefix_end = end;
  b.state.synced_end = std::min(b.state.synced_end, end);
}
void Service::FinishPending(Transaction& tx, BlobRecord& b) {
  if (!b.pending)
    return;
  auto* original = tx.Get<OperationRecord>(*b.pending);
  if (!original)
    return;
  auto op = *original;
  CompletedOperation done;
  if (op.method == MutationMethod::SyncWriter) {
    if (!DurableThrough(tx, b, b.requested_end))
      return;
    b.state.synced_end = std::max(b.state.synced_end, b.requested_end);
    done.value = DurableEnd{b.state.synced_end, b.state.map_version};
  } else {
    uint64_t end = 0;
    if (!Fenced(tx, b, b.deleted, end))
      return;
    if (b.deleted) {
      if (b.active) {
        auto g = Group(tx, b.active);
        Retire(tx, g);
        b.active = 0;
      }
      tx.Put({Table::Reclaim, b.state.blob.low}, UINT64_MAX);
    } else {
      if (b.active)
        Seal(tx, b, end - b.state.sealed_prefix_end);
      if (b.requested_end > end)
        done.status = {KYTESTORE_OUT_OF_RANGE, "truncate exceeds verified EOF"};
      else if (op.method != MutationMethod::CloseWriter)
        Cut(tx, b, b.requested_end);
      ++b.state.map_version;
      if (done.status.ok())
        done.value = AdoptedEnd{b.state.sealed_prefix_end, b.state.map_version};
    }
    DropCandidate(tx, b);
    ReleaseWriter(tx, b);
  }
  op.state = std::move(done);
  tx.Put(*b.pending, std::move(op));
  b.pending.reset();
  if (b.owner && !Live(tx, b.owner)) BeginFence(tx, b);
  Save(tx, b);
}
Status Service::CloseWriter(const Mutation& m, const WriterProgress& w, Decision<AdoptedEnd>& out) {
  return Decide(m, MutationMethod::CloseWriter, w.position.owner.blob.low, Arguments().Add(w), out,
                [&](Transaction& tx, Change& change) -> Status {
                  BlobRecord b;
                  auto key = OpKey(w.position.owner.blob.low, m.operation_id);
                  const auto* prior = tx.Get<BlobRecord>({Table::Blob, w.position.owner.blob.low});
                  if (prior && prior->pending == key) {
                    change.pending = true;
                    return {};
                  }
                  auto s = WriterCheck(tx, w.position, b);
                  if (!s.ok())
                    return s;
                  if (w.outcome_unknown && b.active) {
                    if (!w.tail && w.position.map_version != b.state.map_version)
                      return {KYTESTORE_CONFLICT, "unbound close refers to an older active-group view"};
                    if (w.tail) {
                      auto g = Group(tx, b.active);
                      s = Progress(g, *w.tail);
                      if (!s.ok())
                        return s;
                      Save(tx, g);
                    }
                    b.pending = key;
                    b.requested_end = 0;
                    BeginFence(tx, b);
                    change.pending = true;
                    return {};
                  }
                  s = SetProgress(tx, b, w);
                  if (!s.ok())
                    return s;
                  if (b.active)
                    Seal(tx, b, w.tail->confirmed_length);
                  DropCandidate(tx, b);
                  ReleaseWriter(tx, b);
                  ++b.state.map_version;
                  Save(tx, b);
                  change.value = AdoptedEnd{b.state.sealed_prefix_end, b.state.map_version};
                  return {};
                });
}
Status Service::SyncWriter(const Mutation& m, const WriterProgress& w, uint64_t end, Decision<DurableEnd>& out) {
  const auto id = w.position.owner.blob;
  return Decide(m, MutationMethod::SyncWriter, id.low, Arguments().Add(w).Add(end), out,
                [&](Transaction& tx, Change& change) -> Status {
                  BlobRecord b;
                  auto s = Load(tx, id, b);
                  if (!s.ok())
                    return s;
                  auto key = OpKey(id.low, m.operation_id);
                  if (b.pending == key) {
                    change.pending = true;
                    return {};
                  }
                  s = WriterCheck(tx, w.position, b);
                  if (!s.ok())
                    return s;
                  s = SetProgress(tx, b, w);
                  if (!s.ok())
                    return s;
                  uint64_t eof = b.state.sealed_prefix_end + (w.tail ? w.tail->confirmed_length : 0);
                  if (end > eof)
                    return {KYTESTORE_OUT_OF_RANGE, "barrier beyond confirmed EOF"};
                  if (end > b.state.sealed_prefix_end) {
                    Seal(tx, b, w.tail->confirmed_length);
                    DropCandidate(tx, b);
                    ++b.state.map_version;
                  }
                  if (DurableThrough(tx, b, end)) {
                    b.state.synced_end = std::max(b.state.synced_end, end);
                    change.value = DurableEnd{b.state.synced_end, b.state.map_version};
                  } else {
                    b.pending = key;
                    b.requested_end = end;
                    change.pending = true;
                  }
                  Save(tx, b);
                  return {};
                });
}
Status Service::TruncateBlob(const Mutation& m, BlobId id, uint64_t end, Decision<AdoptedEnd>& out) {
  std::optional<TailProgress> observed;
  auto probe = [&]() -> Status {
    std::optional<ChunkPlan> inspect;
    auto s = Transact(m.call, false, [&](Transaction& tx) -> Status {
      BlobRecord b;
      auto found = Load(tx, id, b);
      if (!found.ok() || b.pending || b.recovering || !b.active || end > b.state.capacity_bytes)
        return found;
      if (b.state.replica_type == ReplicaType::EcAw && end % b.state.ec.stripe_size_bytes)
        return {KYTESTORE_INVALID_ARGUMENT, "aligned EC truncation requires a stripe boundary"};
      auto g = Group(tx, b.active);
      if (end >= g.chunk.plan.blob_start + g.confirmed)
        inspect = std::move(g.chunk.plan);
      return {};
    });
    if (!s.ok() || !inspect)
      return s;
    observed.emplace();
    s = chunks_.InspectTail(m.call, *inspect, *observed);
    if (s.code == KYTESTORE_NOT_FOUND) {
      // Only a durable fence can exclude a late physical Create for this plan.
      observed.reset();
      return {};
    }
    return s;
  };
  return Decide(
      m, MutationMethod::TruncateBlob, id.low, Arguments().Add(id).Add(end), out,
      [&](Transaction& tx, Change& change) -> Status {
        BlobRecord b;
        auto s = Load(tx, id, b);
        if (!s.ok())
          return s;
        if (b.state.replica_type == ReplicaType::EcAw && end % b.state.ec.stripe_size_bytes)
          return {KYTESTORE_INVALID_ARGUMENT, "aligned EC truncation requires a stripe boundary"};
        auto key = OpKey(id.low, m.operation_id);
        if (b.pending == key) {
          change.pending = true;
          return {};
        }
        if (b.pending)
          return {KYTESTORE_BUSY, "another decision is pending"};
        if (end < b.state.first_valid_offset || end > b.state.capacity_bytes ||
            (!b.active && end > b.state.sealed_prefix_end))
          return {KYTESTORE_OUT_OF_RANGE, "truncate outside retained range"};
        if (b.active) {
          auto g = Group(tx, b.active);
          if (observed && !b.recovering && observed->key == g.chunk.plan.key &&
              g.confirmed <= observed->confirmed_length) {
            s = Progress(g, *observed);
            if (!s.ok())
              return s;
            const auto live_end = g.chunk.plan.blob_start + g.confirmed;
            if (end > live_end)
              return {KYTESTORE_OUT_OF_RANGE, "truncate exceeds verified EOF"};
            if (end == live_end) {
              change.value = AdoptedEnd{end, b.state.map_version};
              return {};
            }
          }
          b.pending = key;
          b.requested_end = end;
          BeginFence(tx, b);
          Save(tx, b);
          change.pending = true;
          return {};
        }
        if (end != b.state.sealed_prefix_end) {
          DropCandidate(tx, b);
          Cut(tx, b, end);
          ReleaseWriter(tx, b);
          ++b.state.map_version;
          Save(tx, b);
        }
        change.value = AdoptedEnd{end, b.state.map_version};
        return {};
      },
      probe);
}
Status Service::FTruncateBlob(const Mutation& m, BlobId id, uint64_t before, Decision<RetainedStart>& out) {
  std::optional<TailProgress> observed;
  auto probe = [&]() -> Status {
    BlobState b;
    auto s = StatBlob(m.call, id, b);
    if (!s.ok() || !b.open_tail || before > b.capacity_bytes ||
        before <= b.open_tail->plan.blob_start + b.open_tail->checkin_length)
      return s;
    observed.emplace();
    s = chunks_.InspectTail(m.call, b.open_tail->plan, *observed);
    if (s.code == KYTESTORE_NOT_FOUND)
      return {KYTESTORE_BUSY, "open tail has no verified EOF yet"};
    return s;
  };
  return Decide(
      m, MutationMethod::FTruncateBlob, id.low, Arguments().Add(id).Add(before), out,
      [&](Transaction& tx, Change& change) -> Status {
        BlobRecord b;
        auto s = Load(tx, id, b);
        if (!s.ok())
          return s;
        if (b.pending || b.recovering)
          return {KYTESTORE_BUSY, "another decision is pending"};
        uint64_t eof = b.state.sealed_prefix_end;
        if (b.active) {
          auto g = Group(tx, b.active);
          if (before > eof + g.confirmed && before <= b.state.capacity_bytes) {
            if (!observed || observed->key != g.chunk.plan.key)
              return {KYTESTORE_BUSY, "refresh open tail"};
            s = Progress(g, *observed);
            if (!s.ok())
              return s;
          }
          eof += g.confirmed;
        }
        if (before > eof)
          return {KYTESTORE_OUT_OF_RANGE, "front truncation beyond EOF"};
        const auto target = std::max(before, b.state.first_valid_offset);
        // The open group counts only if it contains data. At EOF, select the last nonempty group.
        auto rows = tx.Range({Table::Mapping, id.low}, {Table::Mapping, id.low, target}, 2, true);
        size_t preceding =
            b.active && eof > b.state.sealed_prefix_end && target >= b.state.sealed_prefix_end ? 0 : 1;
        if (rows.size() > preceding) {
          const auto first = rows[preceding].first.index;
          if (first > b.state.first_valid_offset) {
            tx.Put({Table::Reclaim, id.low}, first);
            b.state.first_valid_offset = first;
            ++b.state.map_version;
            Save(tx, b);
          }
        }
        change.value = RetainedStart{b.state.first_valid_offset, b.state.map_version};
        return {};
      },
      probe);
}
}  // namespace kyte::meta
