#include "shard/ownership.h"

#include <time.h>

#include <algorithm>
#include <chrono>

namespace kytestore::kitecache {
uint64_t Ownership::Now() {
  // Count suspend time as well as process pauses. A clock failure must close admission.
  timespec ts{};
  if (clock_gettime(CLOCK_BOOTTIME, &ts) != 0) return UINT64_MAX;
  return uint64_t(ts.tv_sec) * 1000 + ts.tv_nsec / 1000000;
}

Ownership::Ownership(const Sdk& sdk, const PeerConnection& peer, const KiteCacheOptions& options, std::string identity)
    : sdk_(sdk),
      peer_(peer),
      ns_(ResolveNamespaceId(options.namespace_id)),
      direct_(options.shard_count == 1 && options.bucket_count == 1),
      // Keep the singleton's existing published pointer and fence on its original resource.
      directory_((direct_ ? "kitecache-bucket/" : "kitecache-shard/") + identity),
      ttl_ms_(options.peer.lease_ms ? options.peer.lease_ms : 9000),
      window_(ttl_ms_) {}

Status Ownership::Acquire(PeerInfo self, const std::vector<uint32_t>& buckets) {
  const auto id = self.sdk_id;
  shard_ = self.shard_id;
  resource_ = directory_ + "/" + std::to_string(shard_);
  uint64_t owner = 0;
  auto s = peer_.CachedWriter(shard_, owner);
  if (s.code == KYTESTORE_NOT_FOUND) return {KYTESTORE_BUSY, "shard election is pending"};
  if (!s.ok()) return s;
  if (id != owner) return {KYTESTORE_BUSY, "another SDK owns this shard"};
  const auto sent = Now();
  if (sent == UINT64_MAX) return {KYTESTORE_UNAVAILABLE};
  s = sdk_.AcquireLease(ns_, resource_, id, ttl_ms_, grant_);
  if (!s.ok()) return s;
  window_.Begin(sent);
  if (!Live()) {
    Release();
    return {KYTESTORE_UNAVAILABLE, "shard grant expired during acquisition"};
  }
  stop_ = false;
  try {
    heartbeat_ = std::thread(&Ownership::Heartbeat, this, grant_);
    // No bucket is admitted until every batch is bound. Releasing the parent rolls back any partial
    // reservation, including a committed batch whose reply was lost. The persisted pointers survive.
    if (!direct_)
      for (size_t i = 0; i < buckets.size(); i += KYTESTORE_LEASE_HEAD_BATCH_MAX) {
        const auto end = std::min(buckets.size(), i + KYTESTORE_LEASE_HEAD_BATCH_MAX);
        std::vector<uint64_t> ids(buckets.begin() + i, buckets.begin() + end);
        std::vector<BlobId> heads;
        s = sdk_.BindLeaseHeads(ns_, resource_, grant_, directory_, ids, heads);
        if (!s.ok() || !Live()) {
          Release();
          return s.ok() ? Status{KYTESTORE_CONFLICT} : s;
        }
        for (size_t j = 0; j < heads.size(); ++j) heads_.emplace(buckets[i + j], heads[j]);
      }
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
  heads_.clear();
}

void Ownership::Heartbeat(kytestore_lease_state_t token) {
  const auto period = RenewalPeriodMs();
  const auto retry = std::min(250u, period / 2);
  auto delay = period;
  for (;;) {
    {
      std::unique_lock lock(mutex_);
      if (wake_.wait_for(lock, std::chrono::milliseconds(delay), [this] { return stop_; })) return;
    }
    if (!Live()) return;
    uint64_t owner = 0;
    auto s = peer_.CachedWriter(shard_, owner);
    if ((s.ok() && owner != token.owner) || s.code == KYTESTORE_CLOSED || s.code == KYTESTORE_NOT_FOUND) {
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

Status Ownership::CheckGrant() const {
  if (!Live()) return {KYTESTORE_CONFLICT};
  // All slots were bound before activation. MS cannot rebind them while this parent fence is live.
  // The controller serializes changes to heads_ and revokes the grant on an ambiguous publication.
  kytestore_lease_state_t state{};
  auto s = sdk_.InspectLease(ns_, resource_, state);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
  if (!s.ok() || !Live() || state.owner != grant_.owner || state.fence != grant_.fence ||
      state.head.high != grant_.head.high || state.head.low != grant_.head.low) {
    window_.Revoke();  // Stop foreground admission as soon as MS disproves local authority.
    return {KYTESTORE_CONFLICT, "bucket cleanup lost its grant"};
  }
  return {};
}

Status Ownership::Publish(uint32_t bucket, BlobId next) {
  // Only MS can switch the reachable head. No publication may follow an ambiguous switch on the same fence.
  if (!Live()) return {KYTESTORE_CONFLICT, "bucket ownership expired during upload"};
  auto s = direct_ ? sdk_.PublishLeaseHead(ns_, resource_, grant_, next)
                   : sdk_.PublishBoundHead(ns_, resource_, grant_, directory_, bucket, next);
  if (s.ok()) {
    if (direct_)
      grant_.head = next;
    else
      heads_.at(bucket) = next;
  } else if (s.code == KYTESTORE_OUTCOME_UNKNOWN || s.code == KYTESTORE_CONFLICT)
    Revoke();
  return s;
}
}  // namespace kytestore::kitecache
