#include <algorithm>

#include "kyte/meta/blob_validation.h"
#include "kyte/meta/frozen_quorum.h"
#include "kyte/meta/service.h"
#include "kyte/protocol/read_sources.h"

namespace kyte::meta {
void Service::Retire(Transaction& tx, GroupRecord& g, bool batch_deletes) {
  if (g.state == GroupState::Retired) return;
  const bool frozen_tail = g.freeze_operation_id && g.state == GroupState::Active;
  g.state = GroupState::Retired;
  MetadataGc::Member(tx, g.blob.low, g.chunk.plan.key.chunk_id, 0);
  MetadataGc::Schedule(tx, Table::Group, g.chunk.plan.key.chunk_id);
  CancelInstalls(tx, g);
  g.incidents.clear();
  const auto revision = g.NextDecision();
  if (frozen_tail) {
    g.chunk.seal_revision = revision;
    g.chunk.seal_time = tx.NowMicros();
    g.chunk.seal_length = 0;
    g.chunk.uaw.reset();
  }
  StorePage tickets;
  if (batch_deletes) tickets.reserve(3 * g.chunk.plan.replicas.size());
  for (const auto& slot : g.chunk.plan.replicas) {
    const auto i = slot.slot;
    if (g.delete_revisions[i]) continue;  // An existing UID-bound cleanup survives retirement.
    g.delete_revisions[i] = revision;
    if (slot.unique_id && g.freeze_operation_id && !g.durable[i]) {
      // The old unit may be frozen, still writable, or already absent. One
      // UID-bound inspection can finish cleanup in each of those states.
      EnqueueBindingCleanup(tx, g, i, revision);
    } else {
      // A missing UID requires discovery by creation tag. Publish fresh tickets and their two indexes
      // in the same transaction as the retired group, including when a suffix reuses its logical offsets.
      Enqueue(tx, g, slot, DeleteWork{slot.unique_id ? 0 : g.creation_tag}, revision, 0,
              batch_deletes ? &tickets : nullptr);
    }
  }
  if (!tickets.empty()) tx.InsertNew(std::move(tickets));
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
  if (jobs.empty()) return;
  const auto& [job, row] = jobs.front();
  const auto end = std::get<uint64_t>(row);
  auto mappings = tx.Range({Table::Mapping, job.owner}, {Table::Mapping, job.owner, end - 1}, group_limit);
  for (const auto& [key, value] : mappings) {
    auto g = Group(tx, std::get<uint64_t>(value));
    Retire(tx, g);
    tx.Erase(key);
  }
  if (mappings.size() < group_limit) tx.Erase(job);
}
void Service::AppendHealthySeals(Transaction& tx, const GroupRecord& g, uint64_t first_task, StorePage& tickets,
                                 std::vector<WriterSeal>* attempts) {
  for (const auto& slot : g.chunk.plan.replicas) {
    SealWork seal{BlobValidation::SealedUnitEnd(g.chunk, slot.slot), g.chunk.seal_time};
    const auto task = first_task + slot.slot;
    const bool delegated = attempts && slot.unique_id && attempts->size() < GroupGrant::kMaxTargets &&
                           options_.claim_lease_us <= UINT64_MAX - g.chunk.seal_time;
    const auto due = g.chunk.seal_time + (delegated ? options_.claim_lease_us : 0);
    if (delegated)
      attempts->push_back(
          {slot.target,
           slot.endpoint,
           {task, slot.unit_chunk_id, slot.unique_id, g.chunk.seal_revision, seal.seal_time, seal.seal_length}});
    StoreWork(tx,
              {{task, delegated ? 1U : 0U, g.chunk.seal_revision}, g.blob, {g.chunk.plan.key, slot}, std::move(seal)},
              due, &tickets);
  }
}
void Service::Seal(Transaction& tx, BlobRecord& b, uint64_t mapped, std::vector<WriterSeal>* attempts) {
  auto g = Group(tx, b.active);
  if (g.freeze_operation_id) b.last_frozen_group = b.active;
  b.active = 0;
  b.state.sealed_prefix_end = g.chunk.plan.blob_start + mapped;
  if (!mapped) {
    Retire(tx, g);
    return;
  }
  g.MarkSealed(mapped, tx.NowMicros());
  const auto& slots = g.chunk.plan.replicas;
  // A healthy group needs exactly one Seal per slot. Publish every ticket and both indexes in the map transaction.
  // Recovery and damaged slots interleave inspection, Seal and repair tickets in their existing dependency order.
  const bool batch = !g.freeze_operation_id && !g.isolated_slots && g.incidents.empty() &&
                     std::ranges::none_of(g.observations, [](const auto& observation) {
                       return observation && observation->info.disposition.health != kytestore::ReplicaHealth::Healthy;
                     });
  if (batch) {
    StorePage tickets;
    tickets.reserve(3 * slots.size());
    AppendHealthySeals(tx, g, ids_.TakeInTransaction(tx, IdKind::Task, slots.size()), tickets, attempts);
    tx.InsertNew(std::move(tickets));
  } else {
    for (size_t i = 0; i < slots.size(); ++i) {
      const auto& slot = slots[i];
      SealWork seal{BlobValidation::SealedUnitEnd(g.chunk, slot.slot), g.chunk.seal_time,
                    g.freeze_operation_id
                        ? kytestore::ChunkFreezeToken{g.chunk.plan.writer_epoch, g.freeze_operation_id}
                        : kytestore::ChunkFreezeToken{}};
      if (g.freeze_operation_id && !(g.chunk.eligible_slots & (UINT64_C(1) << slot.slot))) {
        seal.admit = true;
        if (!slot.unique_id) seal.creation_tag = g.creation_tag;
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
                  if (!row || row->state == GroupState::Retired) return {KYTESTORE_NOT_FOUND, "unknown retained chunk"};
                  auto g = *row;
                  if (g.state != GroupState::Sealed || revision != g.chunk.seal_revision)
                    return {KYTESTORE_CONFLICT, "seal decision changed"};
                  BlobRecord b;
                  auto s = Load(tx, g.blob, b);
                  if (!s.ok()) return s;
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
                  if (merged.size() > 1024) return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "too many disjoint trim ranges"};
                  if (merged != g.chunk.trim.ranges) {
                    g.chunk.trim = {g.NextDecision(), std::move(merged)};
                    CancelInstalls(tx, g);
                    ++b.state.map_version;
                    for (const auto& r : g.chunk.plan.replicas) {
                      // UAW parity and redo may still cover retained bytes. Physical discard is best effort.
                      if (r.role == UnitRole::Replica) Enqueue(tx, g, r, g.chunk.trim, g.chunk.trim.revision);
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
  b.private_writer = false;
  b.reserved_chunk_ids = {};
  b.recovering = false;
}
void Service::BeginFence(Transaction& tx, BlobRecord& b) {
  if (b.recovering) return;
  if (b.private_writer && !b.active) {
    if (b.staged) {
      // Refill receipts already prove this contiguous prefix. Readers can observe it while the next
      // unfenced group is still being inspected, so publish a distinct routing revision now.
      auto s = ApplyPrivateGroups(tx, b, PrivateGroupUpdate::Publish, nullptr);
      if (!s.ok()) throw StoreFailure{s};
      ++b.state.map_version;
    }
    if (!b.grants.empty()) FenceNextGrant(tx, b);
  }
  if (!b.active) {
    DropCandidate(tx, b);
    ReleaseWriter(tx, b);
  } else {
    b.recovering = true;
    auto g = Group(tx, b.active);
    g.freeze_operation_id = g.NextDecision();
    g.fences.resize(g.chunk.plan.replicas.size());
    g.fence_tasks.resize(g.fences.size());
    FenceWork fence{b.epoch, g.freeze_operation_id, g.chunk.plan.ec};
    if (b.private_writer) fence.creation_tag = g.creation_tag;
    const auto lease_end = b.private_writer ? tx.Required<SessionRecord>({Table::Session, b.owner}).expires : 0;
    if (!b.deleted && g.chunk.plan.replica_count > 1) fence.digest_from = g.confirmed;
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
        g.fence_tasks[slot.slot] = Enqueue(tx, g, slot, fence, g.freeze_operation_id, std::max(due, lease_end));
      }
    }
    Save(tx, g);
  }
  Save(tx, b);
}
bool Service::RemovalFenced(Transaction& tx, BlobRecord& b, const GroupRecord& group) {
  const StoreKey key{Table::RemovalLease, b.state.blob.low};
  const auto* stored = tx.Get<uint64_t>(key);
  uint64_t cutoff;
  if (stored) {
    cutoff = *stored;
  } else {
    // Capture the last possible grant while the Blob lock excludes a concurrent renewal.
    // Earlier sealed groups and private candidates can start reclaiming before the active writer drains.
    cutoff = tx.Required<SessionRecord>({Table::Session, b.owner}).expires;
    tx.Put(key, cutoff);
    tx.Put({Table::Reclaim, b.state.blob.low}, UINT64_MAX);
    DropCandidate(tx, b);
    Save(tx, b);
  }
  if (tx.NowMicros() < cutoff && !FrozenQuorum::BlocksAppend(group)) return false;
  tx.Erase(key);
  return true;
}
bool Service::Fenced(Transaction& tx, BlobRecord& b, uint64_t& end) {
  if (!b.active) {
    end = b.state.sealed_prefix_end;
    return true;
  }
  auto g = Group(tx, b.active);
  const auto& p = g.chunk.plan;
  if (!g.freeze_operation_id || p.writer_epoch != b.epoch || g.fences.size() != p.replicas.size() ||
      g.fence_tasks.size() != g.fences.size())
    throw StoreFailure{{KYTESTORE_CORRUPTION, "missing active writer recovery tickets"}};
  if (b.deleted) return RemovalFenced(tx, b, g);
  if (b.private_writer) {
    // Give reachable slots their first identity lookup before choosing a quorum. A failed device does not
    // hold up voters on other disks. Its grant remains ineligible until a verified return or replacement.
    for (size_t i = 0; i < g.fences.size(); ++i)
      if (!g.fences[i] && !tx.Required<TaskRecord>({Table::Work, g.fence_tasks[i]}).failures) return false;
  }
  if (b.private_writer && FrozenQuorum::EmptyPrivate(g)) {
    end = p.blob_start;
    return true;
  }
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
      if (std::ranges::all_of(g.fences, [](const auto& f) { return f.has_value(); }))
        for (size_t i = 0; i < g.fences.size(); ++i) RecheckFence(tx, g, i, 0, true);
      return false;
    }
    if (p.replica_count > 1 && candidate > g.confirmed) g.seal_digest = FrozenRange{g.confirmed, digest};
    g.confirmed = candidate;
    g.chunk.eligible_slots = eligible;
  }
  end = p.blob_start + g.confirmed;
  Save(tx, g);
  return true;
}
void Service::FinishRecovery(Transaction& tx, BlobRecord& b) {
  // A pending client operation owns its completion record. Otherwise wait for enough frozen replicas or
  // shards to reconstruct a prefix before publishing its end and releasing the writer in the same transaction.
  if (b.pending) {
    FinishPending(tx, b);
    return;
  }
  if (!b.recovering) return;
  uint64_t end;
  if (!Fenced(tx, b, end) || AdvancePrivateFence(tx, b, end)) return;
  if (b.active) Seal(tx, b, end - b.state.sealed_prefix_end);
  DropCandidate(tx, b);
  ReleaseWriter(tx, b);
  ++b.state.map_version;
  Save(tx, b);
}
bool Service::DurableThrough(Transaction& tx, const BlobRecord& b, uint64_t end) {
  auto start = std::max(b.state.synced_end, b.state.first_valid_offset);
  if (start >= end) return true;
  auto floor = tx.Range({Table::Mapping, b.state.blob.low}, {Table::Mapping, b.state.blob.low, start}, 1, true);
  if (floor.empty()) return false;
  auto begin = floor.front().first;
  while (start < end) {
    const auto rows = tx.Range(begin, {Table::Mapping, b.state.blob.low, end - 1}, ReadMapBlock::kMaxGroups);
    std::vector<uint64_t> ids;
    ids.reserve(rows.size());
    for (const auto& [key, row] : rows) ids.push_back(std::get<uint64_t>(row));
    const auto groups = tx.ReadGroups(ids);
    if (groups.empty() || groups.size() != rows.size())
      throw StoreFailure{{KYTESTORE_CORRUPTION, "missing sealed groups in barrier range"}};
    for (size_t i = 0; i < groups.size(); ++i) {
      const auto& g = groups[i];
      const auto at = rows[i].first.index;
      if (g.state != GroupState::Sealed || g.chunk.plan.blob_start != at || at > start ||
          g.chunk.mapped_length <= start - at || g.chunk.mapped_length > UINT64_MAX - at || g.durable.empty() ||
          g.durable.size() != g.chunk.plan.replicas.size())
        throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid sealed group in barrier range"}};
      if (!std::all_of(g.durable.begin(), g.durable.end(), [](bool value) { return value; })) return false;
      start = at + g.chunk.mapped_length;
    }
    begin = {Table::Mapping, b.state.blob.low, start};
  }
  return true;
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
  // The Blob lock covers the entire decision. Detach the exact old group identities before a new writer can
  // reuse these offsets. Bound each mapping query and reuse the bulk group lookup for multi-group cuts.
  for (;;) {
    auto mappings = tx.Range({Table::Mapping, id, end}, {Table::Mapping, id, UINT64_MAX}, ReadMapBlock::kMaxGroups);
    if (mappings.empty()) break;
    if (mappings.size() == 1) {
      auto group = Group(tx, std::get<uint64_t>(mappings.front().second));
      Retire(tx, group);
      tx.Erase(mappings.front().first);
      break;
    }
    std::vector<uint64_t> ids;
    ids.reserve(mappings.size());
    for (const auto& entry : mappings) ids.push_back(std::get<uint64_t>(entry.second));
    auto groups = tx.ReadGroups(ids);
    if (groups.size() != mappings.size()) throw StoreFailure{{KYTESTORE_CORRUPTION, "missing suffix groups"}};
    for (size_t i = 0; i < groups.size(); ++i) {
      Retire(tx, groups[i], true);
      tx.Erase(mappings[i].first);
    }
    if (mappings.size() < ReadMapBlock::kMaxGroups) break;
  }
  b.state.sealed_prefix_end = end;
  b.state.synced_end = std::min(b.state.synced_end, end);
}
void Service::FinishPending(Transaction& tx, BlobRecord& b) {
  if (!b.pending) return;
  auto op = tx.Required<OperationRecord>(*b.pending);
  const bool removal = op.method == MutationMethod::UnlinkBlob || op.method == MutationMethod::DeleteBlob;
  if (removal != b.deleted ||
      (!removal && op.method != MutationMethod::TruncateBlob && op.method != MutationMethod::CloseWriter))
    throw StoreFailure{{KYTESTORE_CORRUPTION, "unexpected pending writer fence"}};
  CompletedOperation done;
  uint64_t end = 0;
  if (!Fenced(tx, b, end) || AdvancePrivateFence(tx, b, end)) return;
  if (b.deleted) {
    if (b.private_writer) RetireGrants(tx, b, b.grants.size());
    if (b.active) {
      auto g = Group(tx, b.active);
      Retire(tx, g);
      b.active = 0;
    }
  } else {
    if (b.active) Seal(tx, b, end - b.state.sealed_prefix_end);
    if (b.requested_end > end)
      done.status = {KYTESTORE_OUT_OF_RANGE, "truncate exceeds verified EOF"};
    else if (op.method != MutationMethod::CloseWriter)
      Cut(tx, b, b.requested_end);
    ++b.state.map_version;
    if (done.status.ok()) done.value = AdoptedEnd{b.state.sealed_prefix_end, b.state.map_version};
  }
  DropCandidate(tx, b);
  ReleaseWriter(tx, b);
  op.state = std::move(done);
  tx.Put(*b.pending, std::move(op));
  b.pending.reset();
  Save(tx, b);
}
Status Service::CloseWriter(const Mutation& m, const WriterProgress& w, Decision<AdoptedEnd>& out) {
  return CloseWriter(m, w, out, nullptr);
}
Status Service::CloseHandle(const Mutation& m, const WriterProgress& w, WriterCloseReply& out) {
  out = {};
  auto s = CloseWriter(m, w, out.decision, &out.seals);
  if (!s.ok() || std::holds_alternative<Pending>(out.decision)) out.seals.clear();
  return s;
}
Status Service::CloseWriter(const Mutation& m, const WriterProgress& w, Decision<AdoptedEnd>& out,
                            std::vector<WriterSeal>* attempts) {
  const auto owner = w.position.owner.session_id;
  auto close_idle = [&](Transaction& tx) {
    // SDK write handles own a session. A shared control session can still have other live Blobs.
    if (attempts && tx.Range({Table::OwnerBlob, owner}, {Table::OwnerBlob, owner, UINT64_MAX}, 1).empty()) {
      const auto session = tx.Required<SessionRecord>({Table::Session, owner});
      EndSession(tx, owner, session);
    }
  };
  return Decide(m, MutationMethod::CloseWriter, w.position.owner.blob.low, Arguments().Add(w).Add(bool(attempts)), out,
                [&](Transaction& tx, Change& change) -> Status {
                  BlobRecord b;
                  if (attempts) attempts->clear();
                  auto key = OpKey(w.position.owner.blob.low, m.operation_id);
                  const auto* prior = tx.Get<BlobRecord>({Table::Blob, w.position.owner.blob.low});
                  if (prior && prior->pending == key) {
                    change.pending = true;
                    return {};
                  }
                  auto s = WriterCheck(tx, w.position, b);
                  if (!s.ok()) return s;
                  if (b.private_writer != w.unpublished.has_value())
                    return {KYTESTORE_CONFLICT, "writer grant protocol changed"};
                  if (b.private_writer) {
                    if (w.outcome_unknown) {
                      // Publish only the confirmed predecessors. Fence the uncertain group, preserving its last
                      // confirmed extent as a floor. Both changes become visible in the same writer decision.
                      const auto previous = b.state.sealed_prefix_end;
                      s = ApplyPrivateGroups(tx, b, PrivateGroupUpdate::Publish, &w);
                      if (!s.ok()) return s;
                      if (b.state.sealed_prefix_end != previous) ++b.state.map_version;
                      if (w.tail && w.tail->confirmed_length) {
                        if (b.grants.empty()) return {KYTESTORE_CONFLICT, "uncertain private tail is missing"};
                        auto tail = Group(tx, b.grants.front());
                        s = Progress(tail, *w.tail);
                        if (!s.ok()) return s;
                        Save(tx, tail);
                      }
                      b.pending = key;
                      BeginFence(tx, b);
                      change.pending = true;
                    } else {
                      s = PublishPrivate(tx, b, w, true, 0, 0, attempts);
                      if (s.ok()) {
                        close_idle(tx);
                        change.value = AdoptedEnd{b.state.sealed_prefix_end, b.state.map_version};
                      }
                    }
                    return s;
                  }
                  // With an unresolved Append, persist the close intent so maintenance can fence the group
                  // and finish this same operation after collecting the ChunkServers' observed lengths.
                  if (w.outcome_unknown && b.active) {
                    if (!w.tail && w.position.map_version != b.state.map_version)
                      return {KYTESTORE_CONFLICT, "unbound close refers to an older active-group view"};
                    if (w.tail) {
                      auto g = Group(tx, b.active);
                      s = Progress(g, *w.tail);
                      if (!s.ok()) return s;
                      Save(tx, g);
                    }
                    b.pending = key;
                    b.requested_end = 0;
                    BeginFence(tx, b);
                    change.pending = true;
                    return {};
                  }
                  // A clean close can publish the acknowledged prefix and release the lease together.
                  s = SetProgress(tx, b, w);
                  if (!s.ok()) return s;
                  if (b.active) Seal(tx, b, w.tail->confirmed_length, attempts);
                  DropCandidate(tx, b);
                  ReleaseWriter(tx, b);
                  close_idle(tx);
                  ++b.state.map_version;
                  Save(tx, b);
                  change.value = AdoptedEnd{b.state.sealed_prefix_end, b.state.map_version};
                  return {};
                });
}
Status Service::SyncWriter(const Mutation& m, const WriterProgress& w, uint64_t end, uint64_t flushed_slots,
                           Decision<DurableEnd>& out) {
  const auto id = w.position.owner.blob;
  return Decide(m, MutationMethod::SyncWriter, id.low, Arguments().Add(w).Add(end).Add(flushed_slots), out,
                [&](Transaction& tx, Change& change) -> Status {
                  BlobRecord b;
                  auto s = Load(tx, id, b);
                  if (!s.ok()) return s;
                  s = WriterCheck(tx, w.position, b);
                  if (!s.ok()) return s;
                  if (b.private_writer != w.unpublished.has_value())
                    return {KYTESTORE_CONFLICT, "writer grant protocol changed"};
                  if (b.private_writer) {
                    s = PublishPrivate(tx, b, w, false, flushed_slots, end);
                    if (s.ok()) change.value = DurableEnd{end, b.state.map_version};
                    return s;
                  }
                  s = SetProgress(tx, b, w);
                  if (!s.ok()) return s;
                  uint64_t eof = b.state.sealed_prefix_end + (w.tail ? w.tail->confirmed_length : 0);
                  if (w.outcome_unknown)
                    return {KYTESTORE_OUTCOME_UNKNOWN, "unresolved writer cannot attest a durable prefix"};
                  if (end != eof) return {KYTESTORE_OUT_OF_RANGE, "barrier must match the confirmed writer EOF"};
                  const auto required = end > b.state.sealed_prefix_end
                                            ? protocol::ReadSources::Mask(BlobValidation::Slots(
                                                  b.state.replica_type, b.state.ec, b.state.replica_count))
                                            : 0;
                  if (flushed_slots != required)
                    return {KYTESTORE_CONFLICT, "missing or unexpected physical flush receipts"};
                  // The active tail is attested at its exact per-unit EOFs. Earlier
                  // groups use MS-owned, durable physical Seal receipts.
                  if (!DurableThrough(tx, b, std::min(end, b.state.sealed_prefix_end)))
                    return {KYTESTORE_BUSY, "waiting for earlier groups' durable Seal receipts"};
                  b.state.synced_end = std::max(b.state.synced_end, end);
                  change.value = DurableEnd{b.state.synced_end, b.state.map_version};
                  Save(tx, b);
                  return {};
                });
}
Status Service::ConfirmSync(const Call& call, const WriterPosition& position, const std::optional<ChunkKey>& key,
                            uint64_t end, DurableEnd& out) {
  DurableEnd result;
  auto s = Transact(call, Access::ReadMap, [&](Transaction& tx) -> Status {
    BlobRecord b;
    auto status = WriterCheck(tx, position, b);
    if (!status.ok()) return status;
    // Read fencing, the published group and its certified boundary from one database snapshot.
    if (b.state.synced_end != end || end < b.state.sealed_prefix_end || (key ? key->chunk_id : 0) != b.active)
      return {KYTESTORE_CONFLICT, "certified Blob boundary or active group changed"};
    if (key) {
      const auto& g = tx.Required<GroupRecord>({Table::Group, b.active});
      if (g.state != GroupState::Active || g.chunk.plan.key != *key || g.confirmed != end - b.state.sealed_prefix_end)
        return {KYTESTORE_CONFLICT, "certified active tail changed"};
    } else if (end != b.state.sealed_prefix_end) {
      return {KYTESTORE_CONFLICT, "certified sealed boundary changed"};
    }
    result = {end, b.state.map_version};
    return {};
  });
  if (s.ok()) out = result;
  return s;
}
Status Service::ProbeTail(const Call& call, BlobId id, uint64_t offset, bool tail_cut,
                          std::optional<TailBound>& bound) {
  BlobState state;
  auto s = StatBlob(call, id, state);
  if (!s.ok() || !state.open_tail || offset > state.CapacityEnd()) return s;
  const auto& tail = *state.open_tail;
  const auto confirmed = tail.plan.blob_start + tail.checkin_length;
  if (offset < confirmed || (!tail_cut && offset == confirmed)) return {};
  uint64_t upper = 0;
  s = chunks_.InspectTail(call, tail.plan, upper);
  if (s.ok()) bound = TailBound{tail.plan.key, tail.plan.blob_start + upper};
  // A tail cut can fall back to the durable freeze decision when a disk is offline.
  if (tail_cut) return {};
  if (s.code == KYTESTORE_NOT_FOUND) return {KYTESTORE_UNAVAILABLE, "physical tail is unavailable"};
  return s;
}
Status Service::TruncateBlob(const Mutation& m, BlobId id, uint64_t end, Decision<AdoptedEnd>& out) {
  std::optional<TailBound> observed;
  return Decide(
      m, MutationMethod::TruncateBlob, id.low, Arguments().Add(id).Add(end), out,
      [&](Transaction& tx, Change& change) -> Status {
        BlobRecord b;
        auto s = Load(tx, id, b);
        if (!s.ok()) return s;
        if (b.state.replica_type == ReplicaType::EcAw && end % b.state.ec.stripe_size_bytes)
          return {KYTESTORE_INVALID_ARGUMENT, "aligned EC truncation requires a stripe boundary"};
        auto key = OpKey(id.low, m.operation_id);
        if (b.pending == key) {
          change.pending = true;
          return {};
        }
        if (b.pending) return {KYTESTORE_BUSY, "another decision is pending"};
        if (end < b.state.first_valid_offset || end > b.state.CapacityEnd() ||
            (!b.active && b.grants.empty() && end > b.state.sealed_prefix_end))
          return {KYTESTORE_OUT_OF_RANGE, "truncate outside retained range"};
        if (b.private_writer && !b.grants.empty()) {
          b.pending = key;
          b.requested_end = end;
          BeginFence(tx, b);
          Save(tx, b);
          change.pending = true;
          return {};
        }
        if (b.active) {
          auto g = Group(tx, b.active);
          const auto confirmed = g.chunk.plan.blob_start + g.confirmed;
          if (observed && !b.recovering && observed->key == g.chunk.plan.key && observed->end >= confirmed) {
            if (end > observed->end) return {KYTESTORE_OUT_OF_RANGE, "truncate exceeds local upper bound"};
            if (end == observed->end && end == confirmed) {
              change.value = AdoptedEnd{end, b.state.map_version};
              return {};
            }
            // If only the physical upper bound reaches the target, settle the
            // tail below. An uncertain writer may never publish another check-in.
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
      [&] { return ProbeTail(m.call, id, end, true, observed); });
}
Status Service::FTruncateBlob(const Mutation& m, BlobId id, uint64_t before, Decision<RetainedStart>& out) {
  std::optional<TailBound> observed;
  return Decide(
      m, MutationMethod::FTruncateBlob, id.low, Arguments().Add(id).Add(before), out,
      [&](Transaction& tx, Change& change) -> Status {
        BlobRecord b;
        auto s = Load(tx, id, b);
        if (!s.ok()) return s;
        if (b.pending || b.recovering) return {KYTESTORE_BUSY, "another decision is pending"};
        uint64_t eof = b.state.sealed_prefix_end;
        if (b.active) {
          auto g = Group(tx, b.active);
          if (before > eof + g.confirmed && before <= b.state.CapacityEnd() &&
              (!observed || observed->key != g.chunk.plan.key || observed->end < eof + g.confirmed ||
               before <= observed->end))
            return {KYTESTORE_BUSY, "awaiting writer check-in at requested offset"};
          eof += g.confirmed;
        }
        if (before > eof) return {KYTESTORE_OUT_OF_RANGE, "front truncation beyond EOF"};
        const auto target = std::max(before, b.state.first_valid_offset);
        // The open group counts only if it contains data. At EOF, select the last nonempty group.
        auto rows = tx.Range({Table::Mapping, id.low}, {Table::Mapping, id.low, target}, 2, true);
        size_t preceding = b.active && eof > b.state.sealed_prefix_end && target >= b.state.sealed_prefix_end ? 0 : 1;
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
      [&] { return ProbeTail(m.call, id, before, false, observed); });
}
}  // namespace kyte::meta
