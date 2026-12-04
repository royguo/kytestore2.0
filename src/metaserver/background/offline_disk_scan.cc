#include "kyte/meta/service.h"
#include "kytestore/log.h"
#include "kytestore/system_util.h"

namespace kyte::meta {
// The Group catalog owns the binding. The ticket index and writer ownership only identify candidates.
class OfflineDiskScan {
 public:
  static void Page(Transaction& tx, const PlacementPolicy& view, OfflineScanRecord& scan, size_t limit,
                   std::vector<uint64_t>& matches) {
    if (scan.writers) {
      Writers(tx, view, scan, limit, matches);
      return;
    }
    if (!scan.ceiling) {
      const auto last = tx.Keys({Table::Group}, {Table::Group, UINT64_MAX}, 1, true);
      if (last.empty()) return;
      scan.ceiling = last.front().owner;
    }
    // A batch of individual index ranges stays bounded even when several disks are isolated together.
    std::array<std::string_view, 16> disks;
    const auto remaining = view.OfflineDisks().subspan(scan.disk_batch);
    const auto count = std::min(disks.size(), remaining.size());
    for (size_t i = 0; i < count; ++i) disks[i] = remaining[i].first;
    auto ids = tx.DiskGroups(std::span(disks).first(count), scan.after, scan.ceiling, limit);
    if (ids) {
      // A ticket and its Group remain in the same MVCC snapshot until the Group is retired and collected.
      for (const auto& group : tx.ReadGroups(*ids)) Match(view, group, matches);
      if (ids->size() == limit && ids->back() < scan.ceiling) {
        scan.after = ids->back();
        return;
      }
      scan.after = 0;
      scan.disk_batch += count;
      if (scan.disk_batch == view.OfflineDisks().size()) {
        scan.writers = true;
        scan.ceiling = scan.disk_batch = 0;
      }
      return;
    }
    // Portable fallback for catalogs without the lifecycle ticket index.
    const auto page = tx.Range({Table::Group, scan.after + 1}, {Table::Group, scan.ceiling}, limit);
    for (const auto& [key, row] : page) Match(view, std::get<GroupRecord>(row), matches);
    if (page.size() == limit && page.back().first.owner < scan.ceiling)
      scan.after = page.back().first.owner;
    else
      scan.after = scan.ceiling = 0;
  }

 private:
  static void Match(const PlacementPolicy& view, const GroupRecord& g, std::vector<uint64_t>& matches) {
    if ((g.state == GroupState::Active || g.state == GroupState::Sealed) &&
        std::ranges::any_of(g.chunk.plan.replicas, [&](const auto& r) { return view.IsOffline(r.target.disk_id); }))
      matches.push_back(g.chunk.plan.key.chunk_id);
  }
  static void Writers(Transaction& tx, const PlacementPolicy& view, OfflineScanRecord& scan, size_t limit,
                      std::vector<uint64_t>& matches) {
    // Unsealed bindings may not have a physical ticket yet. Walk only open writer ownership.
    if (!scan.ceiling) {
      const auto high = tx.Keys({Table::OwnerBlob}, {Table::OwnerBlob, UINT64_MAX, UINT64_MAX}, 1, true);
      if (high.empty()) {
        scan.writers = false;
        return;
      }
      scan.ceiling = high.front().owner;
      scan.ceiling_blob = high.front().index;
    }
    const StoreKey after{Table::OwnerBlob, scan.after, scan.blob};
    const StoreKey high{Table::OwnerBlob, scan.ceiling, scan.ceiling_blob};
    // The preceding owner may have closed between pages. Inclusive keyset pagination handles either result.
    auto keys = tx.Keys(after, high, limit + 1);
    if (!keys.empty() && keys.front() == after) keys.erase(keys.begin());
    if (keys.size() > limit) keys.resize(limit);
    std::vector<uint64_t> ids;
    for (const auto& key : keys)
      if (const auto* b = tx.Get<BlobRecord>({Table::Blob, key.index}); b && b->active) ids.push_back(b->active);
    for (const auto& g : tx.ReadGroups(ids)) Match(view, g, matches);
    if (keys.size() == limit && keys.back() < high) {
      scan.after = keys.back().owner;
      scan.blob = keys.back().index;
    } else {
      scan.after = scan.blob = scan.ceiling = scan.ceiling_blob = 0;
      scan.writers = false;
    }
  }
};

Status Service::ReconcileOffline(const Call& call, OfflineScanPoll& poll, bool& more) try {
  more = false;
  auto view = placement_.Cached(0);
  if (!view || !view->HasOfflineDisks()) return {};
  const auto now = kytestore::SystemUtil::MonotonicMicros();
  if (poll.generation == view->OfflineGeneration() && now < poll.next_check_us) return {};
  if (auto s = ValidateCall(call); !s.ok()) return s;
  constexpr size_t limit = ServiceOptions::kOfflineScanPageGroups;
  const StoreKey cursor{Table::OfflineScan};
  OfflineScanRecord observed, next;
  std::vector<uint64_t> matches;
  uint64_t wait = 0;
  // Read one bounded page under MVCC. Only Groups with a matching current binding need a foreground-visible write.
  auto s = store_.Background(call, false, [&](Transaction& tx) -> Status {
    observed = {};
    if (const auto* previous = tx.Get<OfflineScanRecord>(cursor)) observed = *previous;
    next = observed;
    if (next.generation != view->OfflineGeneration()) next = {view->OfflineGeneration()};
    if (next.disk_batch >= view->OfflineDisks().size())
      return {KYTESTORE_CORRUPTION, "invalid offline scan disk cursor"};
    const auto t = tx.NowMicros();
    wait = next.due_us > t ? next.due_us - t : 0;
    if (wait) return {};
    matches.clear();
    OfflineDiskScan::Page(tx, *view, next, limit, matches);
    if (!next.ceiling && !next.writers && !next.disk_batch)
      next.due_us = kytestore::SystemUtil::DeadlineAfter(t, ServiceOptions::kOfflineScanRepeatUs);
    else
      next.due_us = 0;
    return {};
  });
  if (!s.ok()) return s;
  bool advanced = false;
  size_t scheduled = 0;
  if (!wait) {
    // A concurrent MS can win this page. Revalidate only matching bindings under the write transaction.
    // Cursor advancement and idempotent inspection tickets commit together, including across worker restarts.
    s = store_.Background(call, true, [&](Transaction& tx) -> Status {
      advanced = false;
      scheduled = 0;
      const auto* current = tx.Get<OfflineScanRecord>(cursor);
      if ((current ? *current : OfflineScanRecord{}) != observed) return {};
      for (const auto id : matches) {
        const auto* row = tx.Get<GroupRecord>({Table::Group, id});
        if (!row) continue;
        auto group = *row;
        for (const auto& slot : group.chunk.plan.replicas) {
          if (!view->IsOffline(slot.target.disk_id)) continue;
          const auto previous = group.incidents.size();
          ScheduleCheck(tx, group, slot.slot);
          scheduled += group.incidents.size() - previous;
        }
      }
      tx.Put(cursor, next);
      advanced = true;
      return {};
    });
    if (!s.ok()) return s;
    wait = advanced && next.due_us ? ServiceOptions::kOfflineScanRepeatUs : ServiceOptions::kOfflineScanPagePauseUs;
    more = !advanced || !next.due_us;
    if (advanced) {
      offline_pages_.fetch_add(1, std::memory_order_relaxed);
      offline_checks_.fetch_add(scheduled, std::memory_order_relaxed);
    }
    if (advanced && (scheduled || next.due_us)) {
      LOG_EVERY_N_SECONDS(
          INFO, 10, "event=disk_isolation_scan namespace=%llu after_group=%llu scheduled=%zu completed=%u",
          (unsigned long long)namespace_id_, (unsigned long long)next.after, scheduled, unsigned(next.due_us != 0));
    }
  }
  poll = {view->OfflineGeneration(), kytestore::SystemUtil::DeadlineAfter(now, wait)};
  return {};
} catch (const StoreFailure& error) {
  return error.status;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY, "offline disk scan page allocation failed"};
}
}  // namespace kyte::meta
