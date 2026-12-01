#include "work_claim.h"

#include <algorithm>

#include "kyte/meta/service.h"
#include "kytestore/log.h"
#include "kytestore/protocol/disk_seal.h"
#include "kytestore/system_util.h"

namespace kyte::meta {
std::optional<size_t> WorkClaimWindow::SelectPacket(std::span<const Target> busy, std::span<const Packet> packets,
                                                    size_t free_lanes, const Target& target, bool batch) {
  size_t occupied = std::ranges::count(busy, target);
  for (size_t i = 0; i < packets.size(); ++i) {
    const auto& packet = packets[i];
    if (packet.disk != target) continue;
    ++occupied;
    if (batch && packet.batch && packet.entries < kytestore::protocol::kDiskSealBatch) return i;
  }
  // Ordinary Seals may span several lane turns. Other operations claim a ticket only for immediate dispatch.
  if (occupied >= ServiceOptions::kPhysicalPerDisk || (!batch && packets.size() >= free_lanes)) return std::nullopt;
  return packets.size();
}

uint32_t WorkClaimWindow::ClaimLimit(size_t free_lanes, bool foreground_pressure, bool pressure_turn_due) {
  if (!free_lanes || (foreground_pressure && !pressure_turn_due)) return 0;
  if (!foreground_pressure) return ServiceOptions::kMaxWorkClaim;
  return std::min<size_t>(ServiceOptions::kPressureClaimTickets, free_lanes * ServiceOptions::kPhysicalPerDisk);
}

bool WorkClaimWindow::Assign(const ReplicaWork& work) {
  const auto& target = work.target.replica.target;
  // The first batch reply has a success bitmap. A missing bit needs an individual diagnostic on retry.
  const bool batch = work.OrdinarySeal() && work.ticket.claim_generation == 0;
  const auto index = SelectPacket(busy, packets, free_lanes, target, batch);
  if (!index) return false;
  if (*index == packets.size()) packets.push_back({target, 0, batch});
  ++packets[*index].entries;
  assignment.push_back(*index);
  return true;
}

bool Service::YieldToForeground() {
  if (!store_.ForegroundBusy()) return false;
  pressure_yields_.fetch_add(1, std::memory_order_relaxed);
  return true;
}

Status Service::ClaimWork(const Call& c, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>& out) {
  bool advanced;
  return ClaimReady(c, worker, limit, out, advanced);
}

Status Service::ClaimReady(const Call& c, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>& out,
                           bool& advanced, WorkClaimWindow* window) {
  out.clear();
  advanced = false;
  if (worker.empty() || worker.size() > ServiceOptions::kMaxWorkOwnerBytes || !limit ||
      limit > ServiceOptions::kMaxWorkClaim)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid work request"};
  // Skip contended dependencies and revalidate every dispatched decision under its task and group locks.
  std::vector<ReplicaWork> batch;
  const auto start = kytestore::SystemUtil::MonotonicMicros();
  auto next = StoreKey{Table::Ready};
  uint64_t through = window ? window->through_us : 0;
  auto s = Transact(c, Access::ClaimWork, [&](Transaction& tx) -> Status {
    if (window) {
      window->packets.clear();
      window->assignment.clear();
    }
    const size_t scan = window ? std::min(ServiceOptions::kMaxWorkClaim, 2 * limit + 8) : limit;
    // A saved sweep boundary may be in the future after the metastore clock moves backwards.
    through = through ? std::min(through, tx.NowMicros()) : tx.NowMicros();
    auto due = tx.Range(window ? window->next : StoreKey{Table::Ready}, {Table::Ready, through, UINT64_MAX}, scan);
    std::vector<StoreKey> keys, removed;
    StorePage writes;
    keys.reserve(due.size());
    for (const auto& [key, row] : due) {
      const auto id = std::get<uint64_t>(row);
      if (!id || key.index != id) return {KYTESTORE_CORRUPTION, "invalid Ready ticket identity"};
      keys.push_back({Table::Work, id});
    }
    const auto busy_tasks = tx.PrefetchWorkRows(Table::Work, keys, true);
    std::vector<StoreKey> groups;
    groups.reserve(keys.size());
    for (const auto& key : keys)
      if (!std::binary_search(busy_tasks.begin(), busy_tasks.end(), key))
        groups.emplace_back(Table::Group, tx.Required<TaskRecord>(key).work.target.chunk.chunk_id);
    std::sort(groups.begin(), groups.end());
    groups.erase(std::unique(groups.begin(), groups.end()), groups.end());
    const auto busy_groups = tx.PrefetchWorkRows(Table::Group, groups, true);
    busy_tasks_.fetch_add(busy_tasks.size(), std::memory_order_relaxed);
    busy_groups_.fetch_add(busy_groups.size(), std::memory_order_relaxed);
    if (!due.empty()) last_due_age_us_.store(tx.NowMicros() - due.front().first.owner, std::memory_order_relaxed);
    for (const auto& [key, row] : due) {
      // A disk with slow calls must not hide other disks behind it in the due-time index.
      next = key.index == UINT64_MAX ? StoreKey{Table::Ready, key.owner + 1}
                                     : StoreKey{Table::Ready, key.owner, key.index + 1};

      const auto id = std::get<uint64_t>(row);
      const StoreKey work_key{Table::Work, id};
      if (std::binary_search(busy_tasks.begin(), busy_tasks.end(), work_key)) continue;
      const auto& original = tx.Required<TaskRecord>(work_key);
      if (original.complete || original.work.ticket.task_id != id || original.expires != key.owner)
        return {KYTESTORE_CORRUPTION, "Ready index disagrees with the work ticket"};
      const StoreKey group_key{Table::Group, original.work.target.chunk.chunk_id};
      if (std::binary_search(busy_groups.begin(), busy_groups.end(), group_key)) continue;
      auto task = original;

      // Independent slots may share this group. Hold its current revision stable through the claim.
      const auto& g = tx.Required<GroupRecord>(group_key);
      if (!TaskCurrent(g, task.work)) {
        task.complete = true;
        task.claim_owner.clear();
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
        if (window && !window->Assign(task.work)) continue;
        if (task.work.ticket.claim_generation == UINT64_MAX)
          return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "work claim generation exhausted"};
        const auto generation = ++task.work.ticket.claim_generation;
        if (generation > (UINT64_MAX - tx.NowMicros()) / options_.claim_lease_us)
          return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "work claim expiry exhausted"};
        task.expires = tx.NowMicros() + generation * options_.claim_lease_us;
        task.claim_owner = worker;
        writes.emplace_back(StoreKey{Table::Ready, task.expires, id}, id);
        batch.push_back(task.work);
      }
      removed.push_back(key);
      writes.emplace_back(StoreKey{Table::Work, id}, std::move(task));
      if (batch.size() == limit) break;
    }
    // Walk forward over consumed and busy entries. Restart at the oldest due key after this finite sweep;
    // arrivals and rows unlocked behind the cursor cannot be hidden by a continuously growing backlog.
    if (due.empty() || (due.size() < scan && batch.size() < limit)) next = {Table::Ready};
    tx.EraseReady(removed);
    tx.PutWorkRows(std::move(writes));
    advanced = !removed.empty() || (window && next != StoreKey{Table::Ready});
    return {};
  });
  work_stage_calls_[Claim].fetch_add(1, std::memory_order_relaxed);
  work_stage_us_[Claim].fetch_add(kytestore::SystemUtil::MonotonicMicros() - start, std::memory_order_relaxed);
  if (window) {
    window->next = s.ok() ? std::move(next) : StoreKey{Table::Ready};
    window->through_us = window->next == StoreKey{Table::Ready} ? 0 : through;
  }
  if (!s.ok()) {
    advanced = false;
    return s;
  }
  // A local candidate becomes a grant only after the store confirms commit.
  for (const auto& work : batch) {
    const auto& ticket = work.ticket;
    if (ticket.claim_generation > 1)
      LOG(INFO,
          (kytestore::logging::Fields{work.target.replica.unique_id, work.target.replica.target.node_id,
                                      work.target.replica.target.disk_id}),
          "event=work_reclaimed namespace_id=%llu task=%llu operation=%s owner=%.*s generation=%llu lease_us=%llu",
          (unsigned long long)c.namespace_id, (unsigned long long)ticket.task_id,
          ReplicaWork::kNames[work.Operation()].data(), int(worker.size()), worker.data(),
          (unsigned long long)ticket.claim_generation,
          (unsigned long long)(ticket.claim_generation * options_.claim_lease_us));
  }
  out = std::move(batch);
  return s;
}
}  // namespace kyte::meta
