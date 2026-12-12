#include "protocol/topology/types.h"
#include "sdk/core/blob_runtime.h"
#include "sdk/peer/runtime.h"

namespace kytestore::blob::peer {
Status Runtime::LoadRoutes(const Deadline& d) {
  if (d.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  kyte::root::topology::Request request{};
  request.op = kyte::root::topology::Op::List;
  request.ns = scope_.namespace_id;
  request.shards = scope_.shard_count;
  request.group = scope_.group;
  kyte::root::topology::Reply reply;
  const auto start = SystemUtil::MonotonicMillis();
  auto s = client_.runtime->directory.Roots().PluginTopology(request, reply, d.Remaining());
  if (!s.ok()) return {static_cast<kytestore_status_t>(s.code), static_cast<kytestore_status_t>(s.cause)};
  TopologySnapshot next;
  next.Assign(scope_.shard_count, {reply.members.size(), reply.members.data()});
  // Never hold the lookup lock across network I/O, allocation or destruction of the old snapshot.
  {
    std::lock_guard lock(mutex_);
    std::swap(routes_, next);
    cached_until_ = start + options_.route_cache_ms;
    negative_until_ = 0;
  }
  return {};
}

void Runtime::RequestRefresh() {
  std::lock_guard lock(mutex_);
  if (requested_) return;
  requested_ = true;
  changed_.notify_all();
}

void Runtime::WatchRoutes() noexcept {
  const auto period = std::max(1u, std::min(options_.route_cache_ms / 2, options_.lease_ms / 6));
  const auto cooldown = std::min(25u, period);
  std::unique_lock lock(mutex_);
  auto due = std::chrono::steady_clock::now();
  while (!stopping_) {
    const auto earliest = due + std::chrono::milliseconds(cooldown);
    due += std::chrono::milliseconds(period);
    changed_.wait_until(lock, due, [this] { return stopping_ || requested_; });
    if (requested_ && !stopping_) changed_.wait_until(lock, earliest, [this] { return stopping_.load(); });
    if (stopping_) return;
    requested_ = false;
    lock.unlock();
    try {
      if (Live()) LoadRoutes(Deadline(uint64_t(options_.timeout_ms) * 1000));
    } catch (...) {
      // Keep the old deadline on failure. Expired routes cannot serve traffic.
    }
    due = std::chrono::steady_clock::now();
    lock.lock();
  }
}

Status Runtime::CachedWriters(uint16_t first, uint64_t* ids, size_t count) {
  if (!background_) return {KYTESTORE_UNSUPPORTED, 0};
  if (!Live()) return {KYTESTORE_CLOSED, 0};
  if (first >= scope_.shard_count || count > size_t(scope_.shard_count - first)) return {KYTESTORE_OUT_OF_RANGE, 0};
  {
    std::lock_guard lock(mutex_);
    if (SystemUtil::MonotonicMillis() < cached_until_) {
      // Preserve holes and a single election view across the range. Placement belongs to the caller.
      for (size_t i = 0; i < count; ++i) {
        const auto* writer = routes_.Writer(static_cast<uint16_t>(first + i));
        ids[i] = writer ? writer->sdk_id : 0;
      }
      return {};
    }
  }
  RequestRefresh();
  return {KYTESTORE_UNAVAILABLE, 0};
}

Status Runtime::Resolve(uint64_t id, const Deadline& d, Member& result) {
  const auto cached = [&](bool loaded) -> Status {
    std::lock_guard lock(mutex_);
    const auto now = SystemUtil::MonotonicMillis();
    if (loaded || now < cached_until_) {
      if (const auto* member = routes_.Find(id)) {
        result = *member;
        return {};
      }
      if (loaded) negative_until_ = now + std::min(options_.route_cache_ms, 25u);
      if (now < negative_until_) return {KYTESTORE_NOT_FOUND, 0};
    }
    return {KYTESTORE_BUSY, 0};
  };
  if (auto hit = cached(false); hit.code != KYTESTORE_BUSY) return hit;
  if (background_) {
    RequestRefresh();
    return {KYTESTORE_UNAVAILABLE, 0};
  }
  std::unique_lock refresh(refresh_, std::defer_lock);
  if (!refresh.try_lock_for(std::chrono::microseconds(d.Remaining()))) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  if (auto hit = cached(false); hit.code != KYTESTORE_BUSY) return hit;
  if (auto s = LoadRoutes(d); s.code) return s;
  return cached(true);
}
}  // namespace kytestore::blob::peer
