#include "kyte/meta/service.h"
#include "kytestore/system_util.h"

namespace kyte::meta {
bool Service::SameClaim(const TaskRecord& task, const WorkTicket& ticket, const ReplicaWorkTarget& target) {
  const auto& w = task.work;
  return ticket.task_id == w.ticket.task_id && ticket.claim_generation &&
         ticket.claim_generation == w.ticket.claim_generation &&
         ticket.decision_revision == w.ticket.decision_revision && target.chunk == w.target.chunk &&
         SameUnit(w.target.replica, target.replica);
}
bool Service::ValidReceipt(const UnitWorkReceipt* receipt, const WorkTicket& ticket, const ReplicaWorkTarget& target,
                           const ReplicaSlot& bound, bool deletion) {
  return receipt && receipt->durable && receipt->decision_revision == ticket.decision_revision &&
         receipt->target.chunk == target.chunk && SameUnit(bound, receipt->target.replica, true) &&
         (receipt->absent ? deletion : receipt->target.replica.unique_id != 0);
}
void Service::ConfirmSeal(GroupRecord& g, size_t slot, bool admitting) {
  if (!g.durable[slot] && !admitting) g.source_revision = g.NextDecision();
  g.durable[slot] = true;
}

// The caller groups completions by Blob and Group. Validate against the locked tickets and current instance before
// changing donor eligibility. Commit each touched group once, together with its tickets, indexes and deletion audit.
Status Service::RecordSeals(const Call& c, std::span<WorkResult> completed) {
  return Transact(c, Access::SealReceipts, [&](Transaction& tx) -> Status {
    std::vector<StoreKey> tasks;
    for (const auto& item : completed) tasks.push_back({Table::Work, item.work.ticket.task_id});
    tx.PrefetchTasks(tasks);
    return ApplySeals(tx, completed);
  });
}
Status Service::ConfirmDiskSeals(const Call& c, const DiskSession& disk,
                                 std::span<const kytestore::protocol::DiskSeal> confirmations) {
  if (confirmations.empty() || confirmations.size() > kytestore::protocol::kDiskSealReport)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid disk Seal report size"};
  auto s = ValidateDiskSession(c, disk);
  if (!s.ok()) return s;
  uint64_t accepted = 0;
  s = Transact(c, Access::SealReceipts, [&](Transaction& tx) -> Status {
    std::vector<StoreKey> keys;
    for (const auto& seal : confirmations) keys.push_back({Table::Work, seal.task});
    tx.PrefetchTasks(keys);
    std::vector<WorkResult> verified;
    for (const auto& seen : confirmations) {
      const auto* task = tx.Get<TaskRecord>({Table::Work, seen.task});
      if (!task || task->complete || task->work.ticket.claim_generation != 1) continue;
      const auto& work = task->work;
      const auto& target = work.target.replica;
      const auto* seal = std::get_if<SealWork>(&work.action);
      if (!seal || seal->admit || !seal->freeze.Empty() || disk.target != target.target ||
          seen.chunk != target.unit_chunk_id || !seen.uid || seen.uid != target.unique_id ||
          seen.revision != work.ticket.decision_revision || seen.time != seal->seal_time ||
          seen.end != seal->seal_length)
        continue;
      verified.push_back({work, {}, UnitWorkReceipt{work.target, seen.revision, seen.end, true}});
    }
    // Late, duplicated or replaced tickets are harmless and cannot suppress healthy siblings.
    std::sort(verified.begin(), verified.end(), [](const auto& a, const auto& b) {
      return std::tie(a.work.target.chunk.chunk_id, a.work.ticket.task_id) <
             std::tie(b.work.target.chunk.chunk_id, b.work.ticket.task_id);
    });
    verified.erase(
        std::unique(verified.begin(), verified.end(),
                    [](const auto& a, const auto& b) { return a.work.ticket.task_id == b.work.ticket.task_id; }),
        verified.end());
    accepted = 0;
    return verified.empty() ? Status{} : ApplySeals(tx, verified, &accepted);
  });
  if (s.ok() && accepted) {
    healthy_batches_.fetch_add(1, std::memory_order_relaxed);
    healthy_receipts_.fetch_add(accepted, std::memory_order_relaxed);
    writer_seal_receipts_.fetch_add(accepted, std::memory_order_relaxed);
  }
  return s;
}
Status Service::ApplySeals(Transaction& tx, std::span<WorkResult> results, uint64_t* disk_accepted) {
  std::vector<StoreKey> removed;
  StorePage updates;
  while (!results.empty()) {
    const auto& first = results.front().work;
    const auto count = std::ranges::find_if(results,
                                            [&](const WorkResult& entry) {
                                              return entry.work.target.chunk != first.target.chunk ||
                                                     entry.work.blob.low != first.blob.low ||
                                                     entry.work.blob.high != first.blob.high;
                                            }) -
                       results.begin();
    // A normal sealed predecessor cannot provide a fence for the active writer. Its donor update only needs
    // the Group lock; pending writer decisions are driven by their own fence, check and verification tickets.
    const auto* current = tx.Get<GroupRecord>({Table::Group, first.target.chunk.chunk_id});
    if (!current) {
      if (!disk_accepted) return {KYTESTORE_CONFLICT, "retired Seal group"};
      results = results.subspan(count);
      continue;
    }
    auto g = *current;
    bool changed = false;
    for (const auto& item : results.first(count)) {
      const auto& w = item.work;
      const StoreKey key{Table::Work, w.ticket.task_id};
      const auto* original = tx.Get<TaskRecord>(key);
      if (!original || original->work.blob.low != w.blob.low || original->work.blob.high != w.blob.high ||
          !SameClaim(*original, w.ticket, w.target))
        return {KYTESTORE_CONFLICT, "superseded Seal claim"};
      if (original->complete) continue;
      const auto* seal = std::get_if<SealWork>(&original->work.action);
      const auto* receipt = std::get_if<UnitWorkReceipt>(&item.evidence);
      const auto slot = w.target.replica.slot;
      if (!seal || seal->admit || !seal->freeze.Empty() || !TaskCurrent(g, original->work) ||
          !ValidReceipt(receipt, w.ticket, w.target, g.chunk.plan.replicas[slot], false) ||
          receipt->physical_end != seal->seal_length) {
        if (disk_accepted) continue;
        return {KYTESTORE_CONFLICT, "invalid healthy Seal receipt"};
      }
      if (disk_accepted) ++*disk_accepted;
      g.chunk.plan.replicas[slot].unique_id = receipt->target.replica.unique_id;
      ConfirmSeal(g, slot, false);
      auto task = *original;
      task.complete = true;
      task.last_error = KYTESTORE_OK;
      removed.push_back({Table::Ready, task.expires, w.ticket.task_id});
      updates.emplace_back(key, std::move(task));
      changed = true;
    }
    if (changed) Save(tx, g);
    results = results.subspan(count);
  }
  tx.EraseReady(removed);
  tx.PutTickets(std::move(updates));
  return {};
}

Status Service::ReportResults(const Call& c, std::span<WorkResult> completed) {
  const auto start = kytestore::SystemUtil::MonotonicMicros();
  // Only independent, successful finalizations take the bulk path. Fence, repair and returning sources still use
  // the evidence and state transitions of ReportWork. A stale ticket cannot suppress its healthy siblings.
  auto ordinary = std::partition(completed.begin(), completed.end(), [](const WorkResult& item) {
    const auto* seal = std::get_if<SealWork>(&item.work.action);
    return seal && !seal->admit && seal->freeze.Empty() && item.executed.ok();
  });
  auto healthy = completed.first(ordinary - completed.begin());
  std::sort(healthy.begin(), healthy.end(), [](const auto& a, const auto& b) {
    return std::tie(a.work.blob.low, a.work.target.chunk.chunk_id, a.work.ticket.task_id) <
           std::tie(b.work.blob.low, b.work.target.chunk.chunk_id, b.work.ticket.task_id);
  });
  Status result;
  if (!healthy.empty()) {
    result = {KYTESTORE_DEADLINE_EXCEEDED, "Seal receipt deadline"};
    const v2::local::IoDeadline deadline(c.timeout_us);
    for (unsigned attempt = 0; attempt < 3; ++attempt) {
      Call retry = c;
      retry.timeout_us = deadline.Remaining();
      if (!retry.timeout_us) break;
      result = RecordSeals(retry, healthy);
      if (result.code != KYTESTORE_BUSY) break;
    }
    if (result.ok()) {
      healthy_batches_.fetch_add(1, std::memory_order_relaxed);
      healthy_receipts_.fetch_add(healthy.size(), std::memory_order_relaxed);
    }
    if (result.code == KYTESTORE_CONFLICT || result.code == KYTESTORE_NOT_FOUND) {
      ordinary = completed.begin();
      result = {};
    } else {
      for (auto& item : healthy) CountWork(c, item, result);
    }
  }
  for (auto it = ordinary; it != completed.end(); ++it) {
    auto& item = *it;
    bool obsolete = false;
    auto recorded = RecordWork(c, item.work.ticket, item.work.target, item.executed, item.evidence, &obsolete);
    CountWork(c, item, recorded, obsolete);
    if (result.ok() && (!obsolete || !recorded.ok())) result = recorded.ok() ? item.executed : std::move(recorded);
  }
  work_stage_calls_[Report].fetch_add(1, std::memory_order_relaxed);
  work_stage_us_[Report].fetch_add(kytestore::SystemUtil::MonotonicMicros() - start, std::memory_order_relaxed);
  return result;
}
}  // namespace kyte::meta
