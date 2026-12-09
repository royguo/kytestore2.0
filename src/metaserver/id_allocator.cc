#include "metaserver/id_allocator.h"

#include <algorithm>
#include <utility>

#include "common/log.h"

namespace kyte::meta {
IdAllocator::IdAllocator(MetadataStore& store, uint64_t cluster_id, uint64_t batch, uint64_t watermark)
    : store_(store),
      cluster_id_(cluster_id),
      batch_(batch),
      low_watermark_(watermark),
      worker_(&IdAllocator::Run, this) {}
IdAllocator::~IdAllocator() { Stop(); }

void IdAllocator::Stop() {
  {
    std::lock_guard lock(mutex_);
    stopping_ = true;
  }
  available_.notify_all();
  demand_.notify_one();
  if (worker_.joinable()) worker_.join();
}

uint64_t IdAllocator::TakeLocked(Stream& s, uint64_t count) {
  if (stopping_) return 0;
  if (!s.current.remaining) s.current = std::exchange(s.spare, {});
  auto first = s.current.Take(count);
  if (!first) first = s.spare.Take(count);
  // A wide request may not straddle intervals owned by different MS instances. Trigger a large
  // enough refill even when the configured batch or the remaining fragment is smaller than count.
  if (s.terminal.ok() && ((!first) || (s.current.remaining <= low_watermark_ && !s.spare.remaining))) {
    const auto need = std::max(batch_, count);
    if (s.requested < need) {
      s.requested = need;
      demand_.notify_one();
    }
  }
  return first;
}
uint64_t IdAllocator::TryNext(IdKind kind, uint64_t count) {
  if (kind >= IdKind::Count || !count) return 0;
  std::lock_guard lock(mutex_);
  return TakeLocked(streams_[size_t(kind)], count);
}
Status IdAllocator::WaitNext(IdKind kind, uint64_t count, const v2::local::IoDeadline& deadline, uint64_t& first) {
  first = 0;
  if (kind >= IdKind::Count || !count) return {KYTESTORE_INVALID_ARGUMENT, "invalid ID range request"};
  std::unique_lock lock(mutex_);
  auto& s = streams_[size_t(kind)];
  bool waited = false;
  for (;;) {
    if (stopping_) return {KYTESTORE_UNAVAILABLE, "MS ID allocator stopped"};
    const auto left = deadline.Remaining();
    if (!left) return {KYTESTORE_DEADLINE_EXCEEDED, "deadline waiting for local IDs"};
    if ((first = TakeLocked(s, count))) return {};
    if (!s.terminal.ok()) return s.terminal;
    if (!waited) {
      ++s.waits;
      waited = true;
    }
    if (left == UINT64_MAX)
      available_.wait(lock);
    else
      available_.wait_for(lock, std::chrono::microseconds(std::min<uint64_t>(left, 60'000'000)));
  }
}
uint64_t IdAllocator::TakeInTransaction(Transaction& tx, IdKind kind, uint64_t count) {
  if (kind >= IdKind::Count || !count) throw StoreFailure{{KYTESTORE_INVALID_ARGUMENT, "invalid ID range request"}};
  {
    std::lock_guard lock(mutex_);
    if (stopping_) throw StoreFailure{{KYTESTORE_UNAVAILABLE, "MS ID allocator stopped"}};
    auto& s = streams_[size_t(kind)];
    if (auto first = TakeLocked(s, count)) return first;
    if (!s.terminal.ok()) throw StoreFailure{s.terminal};
    ++s.inline_requests;
  }
  IdRange exact;
  auto status = tx.ReserveIds(kind, count, exact);
  if (status.ok()) {
    if (auto first = exact.Take(count)) return first;
    status = {KYTESTORE_METADATA_LIMIT_EXCEEDED, "contiguous ID range exhausted"};
  }
  // A competing last refill may have won the row lock while this transaction was queued.
  if (status.code == KYTESTORE_METADATA_LIMIT_EXCEEDED) {
    if (auto first = TryNext(kind, count)) return first;
  }
  throw StoreFailure{std::move(status)};
}

void IdAllocator::Run() {
  using namespace std::chrono_literals;
  std::unique_lock lock(mutex_);
  size_t next = 0;
  while (!stopping_) {
    const auto now = Clock::now();
    auto wake = Clock::time_point::max();
    size_t i = next;
    for (size_t n = 0; n < streams_.size(); ++n, i = (i + 1) % streams_.size()) {
      const auto& stream = streams_[i];
      if (!stream.requested) continue;
      if (stream.retry_at <= now) break;
      wake = std::min(wake, stream.retry_at);
    }
    auto& s = streams_[i];
    if (!s.requested || s.retry_at > now) {
      if (wake == Clock::time_point::max())
        demand_.wait(lock);
      else
        demand_.wait_until(lock, wake);
      continue;
    }
    next = (i + 1) % streams_.size();
    const auto count = s.requested;
    lock.unlock();
    IdRange range;
    Status result;
    try {
      result = store_.ReserveIds({cluster_id_, 2'000'000}, IdKind(i), count, range);
    } catch (const StoreFailure& failure) {
      result = failure.status;
    } catch (const std::bad_alloc&) {
      result.code = KYTESTORE_OUT_OF_MEMORY;
    }
    if (result.ok() && (!range.remaining || range.remaining > count || range.remaining > range.last))
      result = {KYTESTORE_CORRUPTION, "invalid committed ID range"};
    if (!result.ok())
      LOG_EVERY_N_SECONDS(WARNING, 30, "MS ID refill cluster_id=%llu kind=%s code=%s detail=%s",
                          static_cast<unsigned long long>(cluster_id_), kIdNames[i].data(),
                          kytestore_status_label(result.code), result.message.c_str());
    lock.lock();
    if (stopping_) return;
    if (!result.ok()) ++s.failures;
    if (result.ok()) {
      // Consecutive intervals owned by this process can serve a wide request across their boundary.
      if (s.current.remaining && s.current.last == range.last - range.remaining && !s.spare.remaining) {
        s.current.remaining += range.remaining;
        s.current.last = range.last;
      } else if (!s.current.remaining) {
        s.current = range;
      } else {
        s.spare = range;
      }
      ++s.refills;
      s.requested = 0;
      s.backoff = 20ms;
      available_.notify_all();
    } else if (result.code == KYTESTORE_METADATA_LIMIT_EXCEEDED || result.code == KYTESTORE_CORRUPTION ||
               result.code == KYTESTORE_INVALID_ARGUMENT || result.code == KYTESTORE_CLUSTER_MISMATCH) {
      s.terminal = std::move(result);
      s.requested = 0;
      available_.notify_all();
    } else {
      // Never publish an uncertain reservation. Other kinds can refill while this one backs off.
      s.retry_at = Clock::now() + s.backoff;
      s.backoff = std::min(1000ms, 2 * s.backoff);
    }
  }
}
void IdAllocator::Metrics(protocol::OpenMetricsCounters& out) const {
  struct Counters {
    uint64_t available;  // Unused committed IDs across both intervals.
    uint64_t refills;    // Successful background reservations.
    uint64_t failures;   // Unsuccessful background reservations.
    uint64_t waits;      // Requests that waited outside a catalog transaction.
    uint64_t in_tx;      // Attempts to reserve a cold span in the catalog transaction.
  };
  std::array<Counters, kIdNames.size()> snapshot;
  {
    std::lock_guard lock(mutex_);
    for (size_t i = 0; i < streams_.size(); ++i) {
      const auto& s = streams_[i];
      snapshot[i] = {s.current.remaining + s.spare.remaining, s.refills, s.failures, s.waits, s.inline_requests};
    }
  }
  out.GaugeFamily("kytestore_metaserver_ids_available");
  for (size_t i = 0; i < snapshot.size(); ++i) out.Sample(snapshot[i].available, {{"kind", kIdNames[i]}});
  out.Family("kytestore_metaserver_id_refills");
  for (size_t i = 0; i < snapshot.size(); ++i) {
    out.Sample(snapshot[i].refills, {{"kind", kIdNames[i]}, {"outcome", "committed"}});
    out.Sample(snapshot[i].failures, {{"kind", kIdNames[i]}, {"outcome", "failed"}});
  }
  out.Family("kytestore_metaserver_id_waits");
  for (size_t i = 0; i < snapshot.size(); ++i) out.Sample(snapshot[i].waits, {{"kind", kIdNames[i]}});
  out.Family("kytestore_metaserver_id_inline_attempts");
  for (size_t i = 0; i < snapshot.size(); ++i) out.Sample(snapshot[i].in_tx, {{"kind", kIdNames[i]}});
}
}  // namespace kyte::meta
