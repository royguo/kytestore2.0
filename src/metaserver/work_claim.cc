#include "work_claim.h"

#include <algorithm>

#include "kyte/meta/service.h"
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

Status Service::ClaimWork(const Call& c, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>& out) {
  bool advanced;
  return ClaimReady(c, worker, limit, out, advanced);
}

Status Service::ClaimReady(const Call& c, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>& out,
                           bool& advanced, WorkClaimWindow* window) {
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
}  // namespace kyte::meta
