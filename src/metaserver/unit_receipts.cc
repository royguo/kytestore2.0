#include "kyte/meta/service.h"
#include "kytestore/system_util.h"

namespace kyte::meta {
bool Service::SameClaim(const TaskRecord& task, const WorkTicket& ticket, const ReplicaWorkTarget& target) {
  const auto& w = task.work;
  return !task.claim_owner.empty() && ticket.task_id == w.ticket.task_id && ticket.claim_generation &&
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
// changing donor eligibility or releasing a retired binding. Commit each touched group once, together with its tickets
// and indexes.
Status Service::RecordUnitReceipts(const Call& c, std::span<WorkResult> completed, std::vector<size_t>& individual,
                                   ReceiptCounts& finished) {
  individual.clear();
  finished = {};
  return Transact(c, Access::UnitReceipts, [&](Transaction& tx) -> Status {
    std::vector<StoreKey> tasks;
    for (const auto& item : completed) tasks.push_back({Table::Work, item.work.ticket.task_id});
    tx.PrefetchWorkRows(Table::Work, tasks);
    // Exact terminal replays have no domain effect. Receipt validation still fences the generation and binding.
    if (std::ranges::all_of(completed, [&](const auto& item) {
          const auto& w = item.work;
          const auto* t = tx.Get<TaskRecord>({Table::Work, w.ticket.task_id});
          return t && t->Completed() && t->work.blob.high == w.blob.high && t->work.blob.low == w.blob.low &&
                 SameClaim(*t, w.ticket, w.target);
        }))
      return {};
    std::vector<StoreKey> groups;
    for (const auto& item : completed) {
      const StoreKey group{Table::Group, item.work.target.chunk.chunk_id};
      if (groups.empty() || groups.back() != group) groups.push_back(group);
    }
    tx.PrefetchWorkRows(Table::Group, groups);
    return ApplyUnitReceipts(tx, completed, individual, finished);
  });
}
Status Service::ApplyUnitReceipts(Transaction& tx, std::span<WorkResult> results, std::vector<size_t>& individual,
                                  ReceiptCounts& finished) {
  std::vector<StoreKey> removed;
  StorePage updates;
  updates.reserve(results.size() * 2);
  const auto* begin = results.data();
  while (!results.empty()) {
    const auto& first = results.front().work;
    const auto count = std::ranges::find_if(results,
                                            [&](const WorkResult& entry) {
                                              return entry.work.target.chunk != first.target.chunk ||
                                                     entry.work.blob.low != first.blob.low ||
                                                     entry.work.blob.high != first.blob.high;
                                            }) -
                       results.begin();
    // Sealed predecessors and retired Groups cannot decide the active writer fence. Pending writer
    // operations are driven by their own fence and verification tickets. Neither finalization needs a Blob lock.
    const auto* current = tx.Get<GroupRecord>({Table::Group, first.target.chunk.chunk_id});
    if (!current || current->blob.low != first.blob.low || current->blob.high != first.blob.high) {
      for (const auto& item : results.first(count)) individual.push_back(&item - begin);
      results = results.subspan(count);
      continue;
    }
    auto g = *current;
    bool changed = false;
    uint64_t last_finished = {};
    for (const auto& item : results.first(count)) {
      const auto& w = item.work;
      const StoreKey key{Table::Work, w.ticket.task_id};
      const auto* original = tx.Get<TaskRecord>(key);
      if (!original || original->work.blob.low != w.blob.low || original->work.blob.high != w.blob.high ||
          !SameClaim(*original, w.ticket, w.target)) {
        individual.push_back(&item - begin);
        continue;
      }
      // Input is sorted by ticket within a Group. A repeated success in this batch has the same effect as a
      // replay after COMMIT. A foreign generation still goes through the independent validation above.
      if (original->Completed() || last_finished == w.ticket.task_id) continue;
      const auto* seal = std::get_if<SealWork>(&original->work.action);
      const auto* receipt = std::get_if<UnitWorkReceipt>(&item.evidence);
      const auto slot = w.target.replica.slot;
      if (!original->work.FinalizesUnit() || !TaskCurrent(g, original->work) ||
          !g.chunk.plan.replicas[slot].unique_id ||
          !ValidReceipt(receipt, w.ticket, w.target, g.chunk.plan.replicas[slot], !seal) ||
          (seal && receipt->physical_end != seal->seal_length)) {
        individual.push_back(&item - begin);
        continue;
      }
      if (seal) {
        if (!g.durable[slot]) {
          ConfirmSeal(g, slot, false);
          changed = true;
        }
        ++finished.seals;
      } else {
        // TaskCurrent matched the retired Group and its exact pending revision. An absent instance
        // is also terminal for this UID. Creation-tag probes must still discover and persist their binding.
        g.delete_revisions[slot] = 0;
        changed = true;
        ++finished.deletes;
      }
      auto task = *original;
      task.state = TaskState::Completed;
      task.last_error = KYTESTORE_OK;
      tx.SaveTask(original, std::move(task), &updates, &removed);
      last_finished = w.ticket.task_id;
    }
    if (changed) updates.emplace_back(StoreKey{Table::Group, first.target.chunk.chunk_id}, std::move(g));
    results = results.subspan(count);
  }
  tx.EraseReady(removed);
  tx.PutWorkRows(std::move(updates));
  return {};
}

Status Service::ReportResults(const Call& c, std::span<WorkResult> completed) {
  const auto start = kytestore::SystemUtil::MonotonicMicros();
  // Only independent, successful finalizations take the bulk path. Fence, repair and returning sources still use
  // the evidence and state transitions of ReportWork. A stale ticket cannot suppress its healthy siblings.
  auto ordinary = std::partition(completed.begin(), completed.end(), [](const WorkResult& item) {
    return item.executed.ok() && item.work.FinalizesUnit();
  });
  auto healthy = completed.first(ordinary - completed.begin());
  std::sort(healthy.begin(), healthy.end(), [](const auto& a, const auto& b) {
    return std::tie(a.work.blob.low, a.work.target.chunk.chunk_id, a.work.ticket.task_id) <
           std::tie(b.work.blob.low, b.work.target.chunk.chunk_id, b.work.ticket.task_id);
  });
  Status result;
  if (!healthy.empty()) {
    result = {KYTESTORE_DEADLINE_EXCEEDED, "physical receipt deadline"};
    const v2::local::IoDeadline deadline(c.timeout_us);
    std::vector<size_t> individual;
    ReceiptCounts finished;
    for (unsigned attempt = 0; attempt < 3; ++attempt) {
      Call retry = c;
      retry.timeout_us = deadline.Remaining();
      if (!retry.timeout_us) break;
      result = RecordUnitReceipts(retry, healthy, individual, finished);
      if (result.code != KYTESTORE_BUSY) break;
    }
    if (result.ok()) {
      // Only the exceptional proofs need the individual reconciliation transaction. Reordering is local
      // to the coordinator and happens after commit so a failed attempt cannot change its retry input.
      size_t accepted = healthy.size();
      for (auto i = individual.rbegin(); i != individual.rend(); ++i) std::swap(healthy[*i], healthy[--accepted]);
      ordinary = completed.begin() + accepted;
      healthy = healthy.first(accepted);
      if (finished.seals) {
        healthy_batches_.fetch_add(1, std::memory_order_relaxed);
        healthy_receipts_.fetch_add(finished.seals, std::memory_order_relaxed);
      }
      if (finished.deletes) {
        delete_batches_.fetch_add(1, std::memory_order_relaxed);
        delete_receipts_.fetch_add(finished.deletes, std::memory_order_relaxed);
      }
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
    WorkOutcome outcome = Complete;
    auto recorded = RecordWork(c, item.work.ticket, item.work.target, item.executed, item.evidence, &outcome);
    CountWork(c, item, recorded, outcome);
    if (result.ok() && (!recorded.ok() || (outcome != Obsolete && outcome != AwaitingReconciliation)))
      result = recorded.ok() ? item.executed : std::move(recorded);
  }
  work_stage_calls_[Report].fetch_add(1, std::memory_order_relaxed);
  work_stage_us_[Report].fetch_add(kytestore::SystemUtil::MonotonicMicros() - start, std::memory_order_relaxed);
  return result;
}
}  // namespace kyte::meta
