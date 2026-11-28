#include <algorithm>

#include "kyte/meta/blob_validation.h"
#include "kyte/meta/service.h"
#include "kyte/protocol/openmetrics_counters.h"
#include "kytestore/log.h"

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
  put({Table::Work, id}, TaskRecord{std::move(work)});
  put({Table::Ready, ready_at, id}, id);
}
bool Service::TaskCurrent(const GroupRecord& g, const ReplicaWork& w) {
  const auto slot = w.target.replica.slot;
  if (slot >= g.chunk.plan.replicas.size()) return false;
  if (std::holds_alternative<VerifyTailWork>(w.action))
    return g.state == GroupState::Active && g.verify_task == w.ticket.task_id &&
           w.ticket.decision_revision == g.freeze_operation_id;
  if (std::holds_alternative<CleanupWork>(w.action))
    return w.target.replica.unique_id && (!SameUnit(w.target.replica, g.chunk.plan.replicas[slot]) ||
                                          ((g.state == GroupState::Sealed || g.state == GroupState::Retired) &&
                                           g.delete_revisions[slot] == w.ticket.decision_revision));
  if (auto* install = std::get_if<InstallWork>(&w.action)) {
    const auto it = std::ranges::find(g.incidents, slot, &SlotIncident::slot);
    return g.state == GroupState::Sealed && it != g.incidents.end() && it->task_id == w.ticket.task_id && it->spare &&
           SameUnit(w.target.replica, *it->spare, true) && it->authority == install->authority &&
           g.binding_revision == install->authority.placement && g.chunk.seal_revision == install->authority.seal &&
           g.chunk.trim.revision == install->authority.trim;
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
Status Service::ClaimReady(const Call& c, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>& out,
                           bool& advanced) {
  out.clear();
  advanced = false;
  if (worker.empty() || !limit || limit > 256) return {KYTESTORE_INVALID_ARGUMENT, "invalid work request"};
  // Only the queue scan may skip locked tickets. Revalidate each decision under its task and group locks.
  std::vector<ReplicaWork> batch;
  auto s = Transact(c, Access::ClaimWork, [&](Transaction& tx) -> Status {
    if (options_.claim_lease_us > UINT64_MAX - tx.NowMicros()) return {KYTESTORE_INTERNAL, "claim expiry overflow"};
    for (const auto& [key, row] : tx.Range({Table::Ready}, {Table::Ready, tx.NowMicros(), UINT64_MAX}, limit)) {
      advanced = true;
      const auto id = std::get<uint64_t>(row);
      auto task = tx.Required<TaskRecord>({Table::Work, id});
      tx.Erase(key);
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
        ++task.work.ticket.claim_generation;
        task.expires = tx.NowMicros() + options_.claim_lease_us;
        tx.Put({Table::Ready, task.expires, id}, id);
        batch.push_back(task.work);
      }
      tx.Put({Table::Work, id}, std::move(task));
    }
    return {};
  });
  if (s.ok()) out = std::move(batch);
  return s;
}
bool Service::ValidFence(const FenceReceipt& receipt, const ReplicaWorkTarget& target, const FenceWork& work) {
  const auto& observed = receipt.fence.writer;
  if (!receipt.fence_revision || observed.freeze_operation_id != work.freeze_operation_id ||
      observed.writer_epoch != work.writer_epoch || observed.redo_end != work.redo_end ||
      observed.digest_from != work.digest_from || !BlobValidation::SameLayout(observed.layout, work.layout) ||
      receipt.fence.target.chunk != target.chunk || !SameUnit(target.replica, receipt.fence.target.replica))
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
  std::shared_ptr<const PlacementPolicy> directory;
  // RS access must never extend the lifetime of a MySQL transaction.
  if (auto* probe = std::get_if<ChunkProbe>(&evidence); execution.ok() && probe && probe->consider_spare)
    placement_.Get(c, 1, directory);
  return RecordWork(c, ticket, target, execution, evidence, directory.get());
}

Status Service::RecordWork(const Call& c, const WorkTicket& ticket, const ReplicaWorkTarget& target,
                           const Status& execution, const WorkEvidence& evidence, const PlacementPolicy* placement) {
  RouteChange transition = RouteChangeCount;
  uint64_t observed_uid = target.replica.unique_id;
  auto recorded = Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    const StoreKey key{Table::Work, ticket.task_id};
    auto* original = tx.Get<TaskRecord>(key);
    if (!original) return {KYTESTORE_NOT_FOUND, "unknown work ticket"};
    auto task = *original;
    auto& w = task.work;
    if (!ticket.claim_generation || ticket.claim_generation != w.ticket.claim_generation ||
        ticket.decision_revision != w.ticket.decision_revision || target.chunk != w.target.chunk ||
        !SameUnit(w.target.replica, target.replica))
      return {KYTESTORE_CONFLICT, "superseded work ticket or target"};
    if (task.complete) return {};
    BlobRecord b;
    if (execution.ok() || w.Operation() == ReplicaWork::VerifyTail || w.Operation() == ReplicaWork::Fence)
      b = tx.Required<BlobRecord>({Table::Blob, w.blob.low});
    auto g = Group(tx, target.chunk.chunk_id);
    if (!TaskCurrent(g, w)) return {KYTESTORE_CONFLICT, "work decision changed"};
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
      repeat_check = !ApplyProbe(tx, b, g, task, *probe, placement);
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
                               (w.Operation() == ReplicaWork::Fence && b.deleted)) &&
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
      if (!f->absent) bound.unique_id = f->stable.unique_id;
      g.fences[i] = *f;
    } else if (auto* repair = std::get_if<RepairWork>(&w.action)) {
      auto status = AdoptRepair(tx, b, g, target, *repair, std::get_if<ReplicaObservation>(&evidence));
      if (!status.ok()) return status;
    } else {
      auto* receipt = std::get_if<UnitWorkReceipt>(&evidence);
      if (!receipt || !receipt->durable || receipt->decision_revision != ticket.decision_revision ||
          receipt->target.chunk != target.chunk || !SameUnit(bound, receipt->target.replica, true) ||
          (receipt->absent ? !std::holds_alternative<DeleteWork>(w.action) : !receipt->target.replica.unique_id))
        return {KYTESTORE_CONFLICT, "missing durable instance receipt"};
      const auto* deletion = std::get_if<DeleteWork>(&w.action);
      if (deletion && !bound.unique_id &&
          (!deletion->creation_tag || deletion->creation_tag != g.creation_tag ||
           receipt->creation_tag != g.creation_tag || receipt->absent))
        return {KYTESTORE_CONFLICT, "missing private creation evidence"};
      if (!receipt->absent) bound.unique_id = receipt->target.replica.unique_id;
      if (deletion) {
        if (deletion->creation_tag) {
          // Persist the observed local UID before a subsequent task can remove it.
          g.delete_revisions[i] = NextDecision(tx);
          Enqueue(tx, g, bound, DeleteWork{}, g.delete_revisions[i]);
        } else {
          g.delete_revisions[i] = 0;
        }
      }
      if (auto* seal = std::get_if<SealWork>(&w.action)) {
        if (receipt->physical_end != seal->seal_length) return {KYTESTORE_CONFLICT, "wrong durable unit end"};
        if (!g.durable[i] && !seal->admit) g.source_revision = NextDecision(tx);
        g.durable[i] = true;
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
    ReclaimPrefix(tx, limit);
    return {};
  });
}

// Claim a persistent ticket, issue its physical RPC outside the transaction, then record evidence against
// the claim generation. A late worker must not publish into a replacement binding.
Status Service::ProcessReplicaWork(const Call& c, std::string_view worker, uint32_t limit, uint32_t& processed) {
  processed = 0;
  if (!limit || limit > 256) return {KYTESTORE_INVALID_ARGUMENT, "invalid physical work budget"};
  Status result;
  std::vector<ReplicaWork> work;
  for (; processed < limit; ++processed) {
    bool advanced;
    auto status = ClaimReady(c, worker, 1, work, advanced);
    if (!status.ok()) return status;
    if (!advanced) break;
    if (work.empty()) continue;
    const auto& w = work.front();
    WorkEvidence evidence;
    Status executed;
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
    const auto kind = w.Operation();
    const auto& slot = w.target.replica;
    auto reported = ReportWork(c, w.ticket, w.target, executed, evidence);
    const auto& failure = reported.ok() ? executed : reported;
    if (!failure.ok())
      LOG_EVERY_N_SECONDS(
          WARNING, 10, (kytestore::logging::Fields{slot.unique_id, slot.target.node_id, slot.target.disk_id}),
          "MS physical work op=%.*s phase=%s task=%llu namespace=%llu blob=%llu group=%llu chunk=%llu decision=%llu "
          "code=%s cause=%s detail=%s",
          int(ReplicaWork::kNames[kind].size()), ReplicaWork::kNames[kind].data(), reported.ok() ? "execute" : "record",
          (unsigned long long)w.ticket.task_id, (unsigned long long)w.blob.high, (unsigned long long)w.blob.low,
          (unsigned long long)w.target.chunk.chunk_id, (unsigned long long)slot.unit_chunk_id,
          (unsigned long long)w.ticket.decision_revision, kytestore_status_label(failure.code),
          kytestore_status_label(failure.cause_code), failure.message.c_str());
    const auto outcome = !reported.ok() ? Unconfirmed : executed.ok() ? Complete : Retry;
    work_attempts_[kind][outcome].fetch_add(1, std::memory_order_relaxed);
    if (result.ok() && !reported.ok()) result = reported;
    if (result.ok() && !executed.ok()) result = executed;
  }
  return result;
}
std::string Service::WorkMetricsText() const {
  protocol::OpenMetricsCounters out;
  constexpr std::array outcomes{"complete", "retry", "unconfirmed"};
  out.Family("kytestore_metaserver_physical_work_attempts");
  for (size_t i = 0; i < ReplicaWork::Count; ++i)
    for (size_t j = 0; j < outcomes.size(); ++j)
      out.Sample(work_attempts_[i][j].load(std::memory_order_relaxed),
                 {{"operation", ReplicaWork::kNames[i]}, {"outcome", outcomes[j]}});
  out.Family("kytestore_metaserver_replica_route_changes");
  for (size_t i = 0; i < RouteChangeCount; ++i)
    out.Sample(route_changes_[i].load(std::memory_order_relaxed), {{"change", kRouteChanges[i]}});
  gc_.Metrics(out);
  ids_.Metrics(out);
  return out.Finish();
}
}  // namespace kyte::meta
