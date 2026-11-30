#include <algorithm>

#include "kyte/meta/blob_validation.h"
#include "kyte/meta/service.h"
#include "kyte/protocol/openmetrics_counters.h"
#include "kytestore/log.h"
#include "kytestore/system_util.h"

namespace kyte::meta {
uint64_t Service::Enqueue(Transaction& tx, const GroupRecord& g, const ReplicaSlot& slot,
                          decltype(ReplicaWork::action) action, uint64_t revision, uint64_t not_before,
                          StorePage* batch) {
  const auto id = ids_.TakeInTransaction(tx, IdKind::Task);
  StoreWork(tx, {{id, 0, revision}, g.blob, {g.chunk.plan.key, slot}, std::move(action)},
            std::max(not_before, tx.NowMicros()), batch);
  return id;
}
void Service::StoreWork(Transaction& tx, ReplicaWork work, uint64_t ready_at, StorePage* batch) {
  const auto id = work.ticket.task_id;
  auto put = [&](StoreKey key, StoreRow value) {
    if (batch)
      batch->emplace_back(std::move(key), std::move(value));
    else
      tx.Put(std::move(key), std::move(value));
  };
  put(MetadataGc::MemberKey(work.blob.low, work.target.chunk.chunk_id, id), id);
  const auto expires = work.ticket.claim_generation ? ready_at : 0;
  put({Table::Work, id}, TaskRecord{std::move(work), expires});
  put({Table::Ready, ready_at, id}, id);
}
bool Service::TaskCurrent(const GroupRecord& g, const ReplicaWork& w) {
  const auto slot = w.target.replica.slot;
  if (w.target.chunk != g.chunk.plan.key || slot >= g.chunk.plan.replicas.size()) return false;
  if (std::holds_alternative<VerifyTailWork>(w.action))
    return g.state == GroupState::Active && g.verify_task == w.ticket.task_id &&
           w.ticket.decision_revision == g.freeze_operation_id;
  if (const auto* cleanup = std::get_if<CleanupWork>(&w.action))
    return (w.target.replica.unique_id || (cleanup->creation_tag && cleanup->creation_tag == g.creation_tag)) &&
           (!SameUnit(w.target.replica, g.chunk.plan.replicas[slot]) ||
            ((g.state == GroupState::Sealed || g.state == GroupState::Retired) &&
             g.delete_revisions[slot] == w.ticket.decision_revision));
  if (auto* install = std::get_if<InstallWork>(&w.action)) {
    const auto it = std::ranges::find(g.incidents, slot, &SlotIncident::slot);
    return g.state == GroupState::Sealed && it != g.incidents.end() && it->task_id == w.ticket.task_id && it->spare &&
           SameUnit(w.target.replica, *it->spare, true) && it->authority == install->authority &&
           g.Revisions().SameTarget(install->authority);
  }
  if (!SameUnit(w.target.replica, g.chunk.plan.replicas[slot], true)) return false;
  if (std::holds_alternative<CheckChunkWork>(w.action)) {
    const auto it = std::ranges::find(g.incidents, slot, &SlotIncident::slot);
    return (g.state == GroupState::Active || g.state == GroupState::Sealed) && it != g.incidents.end() &&
           it->task_id == w.ticket.task_id && !it->spare;
  }
  if (std::holds_alternative<DeleteWork>(w.action))
    return g.state == GroupState::Retired && w.ticket.decision_revision == g.delete_revisions[slot];
  if (auto* fence = std::get_if<FenceWork>(&w.action))
    return g.state == GroupState::Active && g.freeze_operation_id == fence->freeze_operation_id &&
           g.chunk.plan.writer_epoch == fence->writer_epoch && w.ticket.decision_revision == g.freeze_operation_id;
  if (g.state != GroupState::Sealed || g.RetiringBinding(slot)) return false;
  if (std::holds_alternative<SealWork>(w.action)) return w.ticket.decision_revision == g.chunk.seal_revision;
  if (std::holds_alternative<TrimDecision>(w.action)) return w.ticket.decision_revision == g.chunk.trim.revision;
  const auto* repair = std::get_if<RepairWork>(&w.action);
  if (repair && repair->observe_installation)
    return (g.installation_watches & (UINT64_C(1) << slot)) && w.ticket.decision_revision == g.chunk.seal_revision;
  return repair && w.ticket.decision_revision == g.repair_revisions[slot];
}
Status Service::ClaimWork(const Call& c, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>& out) {
  bool advanced;
  return ClaimReady(c, worker, limit, out, advanced);
}
bool Service::ClaimWindow::Assign(const ReplicaWork& work) {
  const auto& target = work.target.replica.target;
  // A partial batch has no per-item diagnostic. Retry its missing slots individually on a later claim.
  const bool batch = work.OrdinarySeal() && work.ticket.claim_generation == 0;
  size_t occupied = std::ranges::count(busy, target);
  for (size_t i = 0; i < packets.size(); ++i) {
    auto& packet = packets[i];
    if (packet.disk != target) continue;
    ++occupied;
    if (batch && packet.batch && packet.entries < kytestore::protocol::kDiskSealBatch) {
      ++packet.entries;
      assignment.push_back(i);
      return true;
    }
  }
  // Ordinary decisions are replayable and may share one bounded claim page across several lane turns.
  // Other operations only take a ticket that can start immediately.
  if ((!batch && packets.size() >= free_lanes) || occupied >= ServiceOptions::kPhysicalPerDisk) return false;
  assignment.push_back(packets.size());
  packets.push_back({target, 1, batch});
  return true;
}

Status Service::ClaimReady(const Call& c, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>& out,
                           bool& advanced, ClaimWindow* window) {
  out.clear();
  advanced = false;
  if (worker.empty() || !limit || limit > ServiceOptions::kMaxWorkClaim)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid work request"};
  // Only the queue scan may skip locked tickets. Revalidate each decision under its task and group locks.
  std::vector<ReplicaWork> batch;
  const auto start = kytestore::SystemUtil::MonotonicMicros();
  auto next = StoreKey{Table::Ready};
  auto s = Transact(c, Access::ClaimWork, [&](Transaction& tx) -> Status {
    if (options_.claim_lease_us > UINT64_MAX - tx.NowMicros()) return {KYTESTORE_INTERNAL, "claim expiry overflow"};
    if (window) {
      window->packets.clear();
      window->assignment.clear();
    }
    const size_t scan = window ? std::min(ServiceOptions::kMaxWorkClaim, 2 * limit + 8) : limit;
    auto due =
        tx.Range(window ? window->next : StoreKey{Table::Ready}, {Table::Ready, tx.NowMicros(), UINT64_MAX}, scan);
    std::vector<StoreKey> keys, removed;
    StorePage writes;
    keys.reserve(due.size());
    for (const auto& [key, row] : due) keys.push_back({Table::Work, std::get<uint64_t>(row)});
    tx.PrefetchWorkRows(Table::Work, keys);
    std::vector<StoreKey> groups;
    groups.reserve(keys.size());
    for (const auto& key : keys)
      groups.emplace_back(Table::Group, tx.Required<TaskRecord>(key).work.target.chunk.chunk_id);
    std::sort(groups.begin(), groups.end());
    groups.erase(std::unique(groups.begin(), groups.end()), groups.end());
    tx.PrefetchWorkRows(Table::Group, groups);
    if (!due.empty()) last_due_age_us_.store(tx.NowMicros() - due.front().first.owner, std::memory_order_relaxed);
    bool skipped = false;
    for (const auto& [key, row] : due) {
      // A disk with slow calls must not hide other disks behind it in the due-time index.
      next = key.index == UINT64_MAX ? StoreKey{Table::Ready, key.owner + 1}
                                     : StoreKey{Table::Ready, key.owner, key.index + 1};

      const auto id = std::get<uint64_t>(row);
      auto task = tx.Required<TaskRecord>({Table::Work, id});

      // Independent slots may share this group. Hold its current revision stable through the claim.
      const auto& g = tx.Required<GroupRecord>({Table::Group, task.work.target.chunk.chunk_id});
      if (!TaskCurrent(g, task.work)) {
        task.complete = true;
      } else {
        if (task.work.Operation() == ReplicaWork::Install) {
          const auto issue = std::ranges::find(g.incidents, task.work.target.replica.slot, &SlotIncident::slot);
          task.work.target.replica = *issue->spare;
        } else if (task.work.Operation() != ReplicaWork::Cleanup) {
          task.work.target.replica = g.chunk.plan.replicas[task.work.target.replica.slot];
        }
        if (auto* check = std::get_if<CheckChunkWork>(&task.work.action)) {
          const auto issue = std::ranges::find(g.incidents, task.work.target.replica.slot, &SlotIncident::slot);
          const auto now = tx.NowMicros();
          check->consider_spare = g.state == GroupState::Sealed && issue->first_failed_us &&
                                  now >= issue->first_failed_us &&
                                  now - issue->first_failed_us >= options_.missing_chunk_grace_us;
        }
        if (window && !window->Assign(task.work)) {
          skipped = true;
          continue;
        }
        ++task.work.ticket.claim_generation;
        task.expires = tx.NowMicros() + options_.claim_lease_us;
        writes.emplace_back(StoreKey{Table::Ready, task.expires, id}, id);
        batch.push_back(task.work);
      }
      removed.push_back(key);
      writes.emplace_back(StoreKey{Table::Work, id}, std::move(task));
      if (batch.size() == limit) break;
    }
    if (!skipped || due.empty() || (due.size() < scan && batch.size() < limit)) next = {Table::Ready};
    tx.EraseReady(removed);
    tx.PutTickets(std::move(writes));
    advanced = !removed.empty() || (window && next != StoreKey{Table::Ready});
    return {};
  });
  work_stage_calls_[Claim].fetch_add(1, std::memory_order_relaxed);
  work_stage_us_[Claim].fetch_add(kytestore::SystemUtil::MonotonicMicros() - start, std::memory_order_relaxed);
  if (window) {
    window->next = s.ok() ? std::move(next) : StoreKey{Table::Ready};
  }
  if (s.ok()) out = std::move(batch);
  return s;
}
bool Service::ValidFence(const FenceReceipt& receipt, const ReplicaWorkTarget& target, const FenceWork& work) {
  const auto& observed = receipt.fence.writer;
  if ((!receipt.fence_revision && !receipt.absent) || observed.creation_tag != work.creation_tag ||
      observed.freeze_operation_id != work.freeze_operation_id || observed.writer_epoch != work.writer_epoch ||
      observed.redo_end != work.redo_end || observed.digest_from != work.digest_from ||
      !BlobValidation::SameLayout(observed.layout, work.layout) || receipt.fence.target.chunk != target.chunk ||
      !SameUnit(target.replica, receipt.fence.target.replica))
    return false;
  const auto& unit = receipt.stable;
  if (receipt.absent)
    return !target.replica.unique_id && !unit.unique_id && !unit.length && !receipt.redo && !work.redo_end;
  if (!unit.unique_id || (target.replica.unique_id && target.replica.unique_id != unit.unique_id) ||
      !unit.disposition.Valid() || unit.disposition.phase != kytestore::ChunkPhase::Frozen ||
      unit.readable_end > unit.length || bool(work.redo_end) != bool(receipt.redo))
    return false;
  return !receipt.redo ||
         (target.replica.role == UnitRole::Redo && work.redo_end <= unit.readable_end && receipt.redo->Valid(work));
}

Status Service::ReportWork(const Call& c, const WorkTicket& ticket, const ReplicaWorkTarget& target,
                           const Status& execution, const WorkEvidence& evidence) {
  return RecordWork(c, ticket, target, execution, evidence, nullptr);
}

Status Service::RecordWork(const Call& c, const WorkTicket& ticket, const ReplicaWorkTarget& target,
                           const Status& execution, const WorkEvidence& evidence, bool* obsolete) {
  std::shared_ptr<const PlacementPolicy> directory;
  // RS access must finish before taking any catalog locks.
  if (auto* probe = std::get_if<ChunkProbe>(&evidence); execution.ok() && probe && probe->consider_spare)
    placement_.Get(c, 1, directory);
  RouteChange transition = RouteChangeCount;
  uint64_t observed_uid = target.replica.unique_id;
  auto recorded = Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    const StoreKey key{Table::Work, ticket.task_id};
    auto* original = tx.Get<TaskRecord>(key);
    if (!original) return {KYTESTORE_NOT_FOUND, "unknown work ticket"};
    auto task = *original;
    auto& w = task.work;
    if (!SameClaim(task, ticket, target)) return {KYTESTORE_CONFLICT, "superseded work ticket or target"};
    if (task.complete) return {};
    BlobRecord b;
    if (execution.ok() || w.Operation() == ReplicaWork::VerifyTail || w.Operation() == ReplicaWork::Fence)
      b = tx.Required<BlobRecord>({Table::Blob, w.blob.low});
    auto g = Group(tx, target.chunk.chunk_id);
    if (!TaskCurrent(g, w)) {
      if (!obsolete) return {KYTESTORE_CONFLICT, "work decision changed"};
      // A sibling can finish a quorum or replace a binding while this RPC is in flight. Retire only our exact
      // claim, just as the next queue scan would. A foreign generation and malformed evidence remain errors.
      task.complete = true;
      tx.Erase({Table::Ready, task.expires, ticket.task_id});
      tx.Put(key, std::move(task));
      *obsolete = true;
      return {};
    }
    bool repeat_check = false;
    if (execution.ok() && w.Operation() == ReplicaWork::CheckChunk) {
      const auto* probe = std::get_if<ChunkProbe>(&evidence);
      if (!probe) return {KYTESTORE_CONFLICT, "missing direct inspection result"};
      if (const auto& o = probe->observation;
          o && (o->slot != target.replica.slot || o->info.id != target.replica.unit_chunk_id || !o->info.unique_id ||
                !o->info.disposition.Valid() || o->placement_revision != target.chunk.placement_revision ||
                o->creation_epoch != g.chunk.plan.writer_epoch))
        return {KYTESTORE_CONFLICT, "inspection observation does not identify the requested unit"};
      const auto before = g.isolated_slots;
      repeat_check = !ApplyProbe(tx, b, g, task, *probe, directory.get());
      if (g.isolated_slots != before) transition = (before & (UINT64_C(1) << target.replica.slot)) ? Restore : Isolate;
      if (repeat_check) Save(tx, g);
    }
    if (!execution.ok() || repeat_check) {
      if (!b.deleted && !std::holds_alternative<ResolutionFailed>(evidence) &&
          (w.Operation() == ReplicaWork::Fence || w.Operation() == ReplicaWork::Seal ||
           w.Operation() == ReplicaWork::Repair || w.Operation() == ReplicaWork::Trim) &&
          (execution.code == KYTESTORE_OUTCOME_UNKNOWN || execution.code == KYTESTORE_UNAVAILABLE ||
           execution.code == KYTESTORE_IO_TIMEOUT || execution.code == KYTESTORE_DEADLINE_EXCEEDED ||
           execution.code == KYTESTORE_CRC_FAILED || execution.code == KYTESTORE_SEAL_NEEDS_REPAIR ||
           execution.code == KYTESTORE_IO_ERROR || execution.code == KYTESTORE_NOT_FOUND ||
           execution.code == KYTESTORE_CONFLICT)) {
        if (task.target_failed_since_us)
          ScheduleCheck(tx, g, target.replica.slot, task.target_failed_since_us);
        else
          task.target_failed_since_us = tx.NowMicros();
      }
      if (w.Operation() == ReplicaWork::Install) {
        if (std::holds_alternative<InstallTargetUnavailable>(evidence)) {
          const auto now = tx.NowMicros();
          const bool lost_staging = target.replica.unique_id && execution.code == KYTESTORE_NOT_FOUND;
          if (lost_staging || execution.code == KYTESTORE_NO_SPACE ||
              (task.target_failed_since_us && now >= task.target_failed_since_us &&
               now - task.target_failed_since_us >= options_.missing_chunk_grace_us)) {
            auto issue = std::ranges::find(g.incidents, target.replica.slot, &SlotIncident::slot);
            issue->failed_spare_node = target.replica.target.node_id;
            issue->avoid_until_us = now + std::min(options_.missing_chunk_grace_us, UINT64_MAX - now);
            CancelSpare(tx, g, *issue);
            task.complete = true;
            tx.Erase({Table::Ready, task.expires, ticket.task_id});
            tx.Put(key, std::move(task));
            Save(tx, g);
            return {};
          }
          if (!task.target_failed_since_us) task.target_failed_since_us = now;
        } else if (execution.code == KYTESTORE_BUSY) {
          task.target_failed_since_us = 0;
        }
      }
      // An uncertain physical result is retried with the same decision, a new claim and the same target.
      tx.Erase({Table::Ready, task.expires, ticket.task_id});
      const bool unbound = w.Operation() == ReplicaWork::InspectCreation &&
                           (execution.code == KYTESTORE_NOT_FOUND || execution.code == KYTESTORE_CONFLICT);
      task.expires = RetryAt(tx.NowMicros(), ticket.task_id, task.failures,
                             std::min<uint64_t>(options_.claim_lease_us / 2 + 1, 250000),
                             unbound ? ServiceOptions::kUnboundProbeRetryMaxUs : ServiceOptions::kWorkRetryMaxUs);
      if (task.failures < 32) ++task.failures;
      task.last_error = execution.code;
      ++w.ticket.claim_generation;
      tx.Put({Table::Ready, task.expires, ticket.task_id}, ticket.task_id);
      // Even an entirely partitioned group gets another decision after its writer's final grant expires.
      const bool reconsider = (repeat_check || w.Operation() == ReplicaWork::VerifyTail ||
                               (w.Operation() == ReplicaWork::Fence && (b.deleted || b.private_writer))) &&
                              b.recovering;
      tx.Put(key, std::move(task));
      if (reconsider) FinishRecovery(tx, b);
      return {};
    }
    auto i = target.replica.slot;
    auto& bound = g.chunk.plan.replicas[i];
    if (w.Operation() == ReplicaWork::CheckChunk) {
      // ApplyProbe committed the disposition, including any newly staged work.
    } else if (w.Operation() == ReplicaWork::Install) {
      auto status = PublishInstall(tx, b, g, w, std::get_if<ReplicaObservation>(&evidence));
      if (!status.ok()) return status;
      transition = Relocate;
      observed_uid = g.chunk.plan.replicas[target.replica.slot].unique_id;
    } else if (w.Operation() == ReplicaWork::Cleanup) {
      const auto* r = std::get_if<UnitWorkReceipt>(&evidence);
      if (!r || !r->durable || r->decision_revision != ticket.decision_revision || r->target.chunk != target.chunk ||
          !SameUnit(r->target.replica, target.replica))
        return {KYTESTORE_CONFLICT, "missing conditional cleanup receipt"};
      if (g.state == GroupState::Retired && SameUnit(bound, target.replica) &&
          g.delete_revisions[i] == ticket.decision_revision)
        g.delete_revisions[i] = 0;
    } else if (auto* verify = std::get_if<VerifyTailWork>(&w.action)) {
      auto* proof = std::get_if<VerifiedTail>(&evidence);
      if (!proof || !b.recovering || b.active != target.chunk.chunk_id || b.epoch != verify->cut.epoch ||
          proof->hashes.size() != size_t(g.chunk.plan.ec.data_units + g.chunk.plan.ec.parity_units) ||
          !proof->matching || (proof->matching & ~verify->sources))
        return {KYTESTORE_CONFLICT, "invalid frozen tail verification receipt"};
      g.verified_tail = *proof;
    } else if (auto* fence = std::get_if<FenceWork>(&w.action)) {
      auto* f = std::get_if<FenceReceipt>(&evidence);
      if (!f || !b.recovering || b.active != target.chunk.chunk_id || b.epoch != fence->writer_epoch ||
          !ValidFence(*f, target, *fence))
        return {KYTESTORE_CONFLICT, "invalid durable fence evidence"};
      if (bound.unique_id && (f->absent || f->stable.unique_id != bound.unique_id))
        return {KYTESTORE_CONFLICT, "private freeze instance changed"};
      if (!f->absent) bound.unique_id = f->stable.unique_id;
      g.fences[i] = *f;
    } else if (auto* repair = std::get_if<RepairWork>(&w.action)) {
      auto status = AdoptRepair(tx, b, g, target, *repair, std::get_if<ReplicaObservation>(&evidence));
      if (!status.ok()) return status;
    } else {
      auto* receipt = std::get_if<UnitWorkReceipt>(&evidence);
      if (!ValidReceipt(receipt, ticket, target, bound, std::holds_alternative<DeleteWork>(w.action)))
        return {KYTESTORE_CONFLICT, "missing durable instance receipt"};
      const auto* deletion = std::get_if<DeleteWork>(&w.action);
      if (deletion && !bound.unique_id &&
          (!deletion->creation_tag || deletion->creation_tag != g.creation_tag ||
           receipt->creation_tag != g.creation_tag || receipt->absent))
        return {KYTESTORE_CONFLICT, "missing private creation evidence"};
      if (const auto* seal = std::get_if<SealWork>(&w.action);
          seal && !bound.unique_id && (!seal->admit || !seal->creation_tag || receipt->creation_tag != g.creation_tag))
        return {KYTESTORE_CONFLICT, "unbound Seal lacks authorized creation evidence"};
      if (!receipt->absent) bound.unique_id = receipt->target.replica.unique_id;
      if (deletion) {
        if (deletion->creation_tag) {
          // Persist the observed local UID before a subsequent task can remove it.
          g.delete_revisions[i] = g.NextDecision();
          Enqueue(tx, g, bound, DeleteWork{}, g.delete_revisions[i]);
        } else {
          g.delete_revisions[i] = 0;
        }
      }
      if (auto* seal = std::get_if<SealWork>(&w.action)) {
        if (receipt->physical_end != seal->seal_length) return {KYTESTORE_CONFLICT, "wrong durable unit end"};
        ConfirmSeal(g, i, seal->admit);
        if (seal->admit && g.state == GroupState::Sealed) {
          const auto bit = UINT64_C(1) << i;
          auto issue = std::ranges::find(g.incidents, i, &SlotIncident::slot);
          if (issue != g.incidents.end()) {
            CancelSpare(tx, g, *issue, false);
            g.incidents.erase(issue);
          }
          g.observations[i].reset();
          g.chunk.eligible_slots |= bit;
          g.isolated_slots &= ~bit;
          PublishReplicaRoutes(tx, b, g);
        }
      }
    }
    task.complete = true;
    task.last_error = KYTESTORE_OK;
    tx.Erase({Table::Ready, task.expires, ticket.task_id});
    tx.Put(key, std::move(task));
    Save(tx, g);
    if (b.pending)
      FinishPending(tx, b);
    else if (b.recovering)
      FinishRecovery(tx, b);
    return {};
  });
  if (recorded.ok() && transition != RouteChangeCount) {
    route_changes_[transition].fetch_add(1, std::memory_order_relaxed);
    const auto name = kRouteChanges[transition];
    LOG(INFO, (kytestore::logging::Fields{observed_uid, target.replica.target.node_id, target.replica.target.disk_id}),
        "MS replica route change=%.*s namespace=%llu group=%llu slot=%u unit=%llu task=%llu", int(name.size()),
        name.data(), (unsigned long long)c.namespace_id, (unsigned long long)target.chunk.chunk_id,
        unsigned(target.replica.slot), (unsigned long long)target.replica.unit_chunk_id,
        (unsigned long long)ticket.task_id);
  }
  return recorded;
}
Status Service::Maintain(const Call& c, uint32_t limit) {
  if (!limit || limit > 256) return {KYTESTORE_INVALID_ARGUMENT, "invalid maintenance batch size"};
  return Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    ExpireSessions(tx, limit);
    // Bound ticket expansion even when a single cut released thousands of physical units.
    const auto groups = std::min<uint32_t>(limit, 4);
    ReclaimPrefix(tx, groups);
    ReclaimDetached(tx, groups);
    return {};
  });
}

void Service::ExecuteBatch(const Call& call, std::span<WorkResult> items) {
  if (items.size() == 1) {
    ExecuteWork(call, items.front());
    return;
  }
  std::array<kytestore::protocol::DiskSeal, kytestore::protocol::kDiskSealBatch> decisions;
  for (size_t i = 0; i < items.size(); ++i) {
    const auto& w = items[i].work;
    const auto& slot = w.target.replica;
    const auto& seal = std::get<SealWork>(w.action);
    decisions[i] = {w.ticket.task_id,           slot.unit_chunk_id, slot.unique_id,
                    w.ticket.decision_revision, seal.seal_time,     seal.seal_length};
  }
  const auto start = kytestore::SystemUtil::MonotonicMicros();
  control::ReplyHint hint;
  auto physical = call;
  physical.reply_hint = &hint;
  uint64_t confirmed = 0;
  auto status = chunks_.SealBatch(physical, items.front().work.target.replica, std::span(decisions).first(items.size()),
                                  confirmed);
  if (status.code == KYTESTORE_UNSUPPORTED) {
    for (auto& item : items) ExecuteWork(call, item);
    return;
  }
  if (status.ok() && (confirmed >> items.size())) status = {KYTESTORE_PROTOCOL_ERROR, "unexpected Seal result bits"};
  for (size_t i = 0; i < items.size(); ++i) {
    auto& item = items[i];
    if (!status.ok()) {
      item.executed = status;
      if (hint.scope == control::FailureScope::Dependency) item.evidence = ResolutionFailed{};
    } else if (confirmed & (UINT64_C(1) << i)) {
      item.evidence = UnitWorkReceipt{item.work.target, decisions[i].revision, decisions[i].end, true};
    } else {
      item.executed = {KYTESTORE_OUTCOME_UNKNOWN, "disk did not confirm this Seal in the batch"};
    }
  }
  seal_rpc_batches_.fetch_add(1, std::memory_order_relaxed);
  seal_rpc_slots_.fetch_add(items.size(), std::memory_order_relaxed);
  work_stage_calls_[Execute].fetch_add(1, std::memory_order_relaxed);
  work_stage_us_[Execute].fetch_add(kytestore::SystemUtil::MonotonicMicros() - start, std::memory_order_relaxed);
}

void Service::ExecuteWork(const Call& c, WorkResult& item) {
  const auto start = kytestore::SystemUtil::MonotonicMicros();
  const auto& w = item.work;
  auto& executed = item.executed;
  auto& evidence = item.evidence;
  control::ReplyHint hint;
  Call physical = c;
  physical.reply_hint = &hint;
  if (auto* fence = std::get_if<FenceWork>(&w.action)) {
    FenceReceipt receipt;
    executed = chunks_.FenceTail(physical, {w.target, *fence}, receipt);
    if (executed.ok()) evidence = std::move(receipt);
  } else
    executed = chunks_.ApplyWork(physical, w, evidence);
  if (!executed.ok() && hint.scope == control::FailureScope::Dependency) evidence = ResolutionFailed{};
  if (auto* probe = std::get_if<ChunkProbe>(&evidence))
    probe->consider_spare = std::get<CheckChunkWork>(w.action).consider_spare;
  work_stage_calls_[Execute].fetch_add(1, std::memory_order_relaxed);
  work_stage_us_[Execute].fetch_add(kytestore::SystemUtil::MonotonicMicros() - start, std::memory_order_relaxed);
}
void Service::CountWork(const Call& c, const WorkResult& item, const Status& reported, bool obsolete) {
  const auto& w = item.work;
  const auto kind = w.Operation();
  const auto& slot = w.target.replica;
  const auto& failure = reported.ok() ? item.executed : reported;
  if (!failure.ok() && !(reported.ok() && obsolete))
    LOG_EVERY_N_SECONDS(
        WARNING, 10, (kytestore::logging::Fields{slot.unique_id, slot.target.node_id, slot.target.disk_id}),
        "MS physical work op=%.*s phase=%s task=%llu namespace=%llu blob=%llu group=%llu chunk=%llu decision=%llu "
        "code=%s cause=%s detail=%s",
        int(ReplicaWork::kNames[kind].size()), ReplicaWork::kNames[kind].data(), reported.ok() ? "execute" : "record",
        (unsigned long long)w.ticket.task_id, (unsigned long long)w.blob.high, (unsigned long long)w.blob.low,
        (unsigned long long)w.target.chunk.chunk_id, (unsigned long long)slot.unit_chunk_id,
        (unsigned long long)w.ticket.decision_revision, kytestore_status_label(failure.code),
        kytestore_status_label(failure.cause_code), failure.message.c_str());
  const auto outcome = !reported.ok() ? Unconfirmed : obsolete ? Obsolete : item.executed.ok() ? Complete : Retry;
  work_attempts_[kind][outcome].fetch_add(1, std::memory_order_relaxed);
}

// Claim a persistent ticket, issue its physical RPC outside the transaction, then record evidence against
// the claim generation. A late worker must not publish into a replacement binding.
Status Service::ProcessReplicaWork(const Call& c, std::string_view worker, uint32_t limit, uint32_t& processed) {
  processed = 0;
  if (!limit || limit > ServiceOptions::kMaxWorkClaim)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid physical work budget"};
  Status result;
  std::vector<ReplicaWork> work;
  while (processed < limit) {
    bool advanced;
    auto status = ClaimReady(c, worker, limit - processed, work, advanced);
    if (!status.ok()) return status;
    if (!advanced) break;
    std::vector<WorkResult> completed;
    completed.reserve(work.size());
    for (auto& w : work) {
      auto& item = completed.emplace_back(WorkResult{std::move(w), {}, {}});
      ExecuteWork(c, item);
    }
    processed += std::max<size_t>(1, completed.size());
    if (completed.empty()) continue;
    auto reported = ReportResults(c, completed);
    if (result.ok()) result = std::move(reported);
  }
  return result;
}
std::string Service::WorkMetricsText() const {
  protocol::OpenMetricsCounters out;
  constexpr std::array outcomes{"complete", "retry", "unconfirmed", "obsolete"};
  out.Family("kytestore_metaserver_physical_work_attempts");
  for (size_t i = 0; i < ReplicaWork::Count; ++i)
    for (size_t j = 0; j < outcomes.size(); ++j)
      out.Sample(work_attempts_[i][j].load(std::memory_order_relaxed),
                 {{"operation", ReplicaWork::kNames[i]}, {"outcome", outcomes[j]}});
  out.Family("kytestore_metaserver_replica_route_changes");
  for (size_t i = 0; i < RouteChangeCount; ++i)
    out.Sample(route_changes_[i].load(std::memory_order_relaxed), {{"change", kRouteChanges[i]}});
  constexpr std::array stages{"claim", "execute", "report"};
  out.Family("kytestore_metaserver_physical_stage_calls");
  for (size_t i = 0; i < StageCount; ++i) out.Sample(work_stage_calls_[i].load(), {{"stage", stages[i]}});
  out.Family("kytestore_metaserver_physical_stage_microseconds");
  for (size_t i = 0; i < StageCount; ++i) out.Sample(work_stage_us_[i].load(), {{"stage", stages[i]}});
  out.Family("kytestore_metaserver_physical_seal_rpc_batches");
  out.Sample(seal_rpc_batches_.load(), {});
  out.Family("kytestore_metaserver_physical_seal_batched_slots");
  out.Sample(seal_rpc_slots_.load(), {});
  out.Family("kytestore_metaserver_healthy_seal_batches");
  out.Sample(healthy_batches_.load(), {});
  out.Family("kytestore_metaserver_batched_seal_receipts");
  out.Sample(healthy_receipts_.load(), {});
  out.GaugeFamily("kytestore_metaserver_last_due_page_age_microseconds");
  out.Sample(last_due_age_us_.load());
  chunks_.ConnectionMetrics(out);
  gc_.Metrics(out);
  ids_.Metrics(out);
  return out.Finish();
}
}  // namespace kyte::meta
