#include "kyte/meta/physical_work.h"
#include "kytestore/system_util.h"

namespace kyte::meta {
void PhysicalExecutor::ExecuteBatch(const Call& call, std::span<WorkResult> items) {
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
  seal_batches_.fetch_add(1, std::memory_order_relaxed);
  seal_slots_.fetch_add(items.size(), std::memory_order_relaxed);
  calls_.fetch_add(1, std::memory_order_relaxed);
  elapsed_us_.fetch_add(kytestore::SystemUtil::MonotonicMicros() - start, std::memory_order_relaxed);
}

void PhysicalExecutor::ExecuteWork(const Call& c, WorkResult& item) {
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
  calls_.fetch_add(1, std::memory_order_relaxed);
  elapsed_us_.fetch_add(kytestore::SystemUtil::MonotonicMicros() - start, std::memory_order_relaxed);
}
}  // namespace kyte::meta
