#include "bucket/ownership.h"

#include <time.h>

#include <algorithm>
#include <chrono>

namespace kytestore::cache {
uint64_t Ownership::Now() {
  // Count suspend time as well as process pauses. A clock failure must close admission.
  timespec ts{};
  if (clock_gettime(CLOCK_BOOTTIME, &ts) != 0) return UINT64_MAX;
  return uint64_t(ts.tv_sec) * 1000 + ts.tv_nsec / 1000000;
}

Ownership::Ownership(const Sdk& sdk, const PeerConnection& peer, const Options& options, std::string resource)
    : sdk_(sdk),
      peer_(peer),
      ns_(ResolveNamespaceId(options.namespace_id)),
      resource_(std::move(resource)),
      ttl_ms_(options.peer.lease_ms ? options.peer.lease_ms : 9000),
      window_(ttl_ms_) {}

Status Ownership::Acquire(uint64_t id) {
  uint64_t owner = 0;
  auto s = peer_.CachedOwner(0, owner);
  if (!s.ok()) return s;
  if (id != owner) return {KYTESTORE_BUSY, "another SDK owns this bucket"};
  const auto sent = Now();
  if (sent == UINT64_MAX) return {KYTESTORE_UNAVAILABLE};
  s = sdk_.AcquireLease(ns_, resource_, id, ttl_ms_, grant_);
  if (!s.ok()) return s;
  window_.Begin(sent);
  if (!Live()) {
    Release();
    return {KYTESTORE_UNAVAILABLE, "bucket grant expired during acquisition"};
  }
  stop_ = false;
  try {
    heartbeat_ = std::thread(&Ownership::Heartbeat, this, grant_);
  } catch (...) {
    Release();
    throw;
  }
  return {};
}

void Ownership::Release() {
  Revoke();
  if (heartbeat_.joinable()) {
    {
      std::lock_guard lock(mutex_);
      stop_ = true;
    }
    wake_.notify_one();
    heartbeat_.join();
  }
  if (grant_.owner) sdk_.ReleaseLease(ns_, resource_, grant_);
  grant_ = {};
}

void Ownership::Heartbeat(kytestore_lease_state_t token) {
  const auto period = ttl_ms_ / 3;
  const auto retry = std::min(250u, period / 2);
  auto delay = period;
  for (;;) {
    {
      std::unique_lock lock(mutex_);
      if (wake_.wait_for(lock, std::chrono::milliseconds(delay), [this] { return stop_; })) return;
    }
    if (!Live()) return;
    uint64_t owner = 0;
    auto s = peer_.CachedOwner(0, owner);
    if ((s.ok() && owner != token.owner) || s.code == KYTESTORE_CLOSED) {
      Revoke();
      return;
    }
    const auto sent = Now();
    if (s.ok()) s = sdk_.RenewLease(ns_, resource_, ttl_ms_, token);
    if (s.ok()) {
      if (!window_.Extend(sent, Now())) return;
      delay = period;
    } else if (s.code == KYTESTORE_CONFLICT || s.code == KYTESTORE_CLOSED || s.code == KYTESTORE_NOT_FOUND) {
      Revoke();
      return;
    } else {
      // An ambiguous renewal can never extend local service. Retry while the last confirmed grant is valid.
      delay = retry;
    }
  }
}

Status Ownership::Publish(BlobId next) {
  // Only MS can switch the reachable head. No publication may follow an ambiguous switch on the same fence.
  if (!Live()) return {KYTESTORE_CONFLICT, "bucket ownership expired during upload"};
  auto s = sdk_.PublishLeaseHead(ns_, resource_, grant_, next);
  if (s.ok())
    grant_.head = next;
  else if (s.code == KYTESTORE_OUTCOME_UNKNOWN || s.code == KYTESTORE_CONFLICT)
    Revoke();
  return s;
}
}  // namespace kytestore::cache
