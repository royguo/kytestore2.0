#pragma once
#include <atomic>
#include <condition_variable>
#include <map>
#include <mutex>
#include <thread>

#include "kytestore/kitecache/kitecache.h"

namespace kytestore::kitecache {
// A conservative local window for one MS fence. Only acquisition may reopen a closed window.
class LeaseWindow {
 public:
  explicit LeaseWindow(uint32_t ttl_ms) : usable_ms_(ttl_ms - ttl_ms / 9) {}
  void Begin(uint64_t sent) { deadline_ = sent + usable_ms_; }
  void Revoke() { deadline_ = 0; }
  bool Live(uint64_t now) {
    auto end = deadline_.load();
    while (end && now >= end) {
      if (deadline_.compare_exchange_strong(end, 0)) return false;
    }
    return end != 0;
  }
  bool Extend(uint64_t sent, uint64_t now) {
    auto end = deadline_.load();
    const auto next = sent + usable_ms_;
    if (!end || now >= end || now >= next) {
      Revoke();
      return false;
    }
    return deadline_.compare_exchange_strong(end, next);
  }

 private:
  const uint32_t usable_ms_;  // Local lifetime from request start. Reserve one second out of a nine-second lease.
  std::atomic<uint64_t> deadline_{0};  // Exclusive local cutoff in boot-time milliseconds. Zero revokes this fence.
};

// Only the publication path acquires, releases or replaces a grant. Foreground KV operations read the window.
class Ownership {
 public:
  Ownership(const Sdk&, const PeerConnection&, const KiteCacheOptions&, std::string identity);
  ~Ownership() { Release(); }
  Status Acquire(PeerInfo self, const std::vector<uint32_t>& buckets);
  void Release();
  uint32_t RenewalPeriodMs() const { return ttl_ms_ / 3; }
  bool Live() const { return window_.Live(Now()); }
  void Revoke() { window_.Revoke(); }
  Status Publish(uint32_t bucket, BlobId next);
  BlobId Head(uint32_t bucket) const { return direct_ ? grant_.head : heads_.at(bucket); }
  // The control mutex covers all reads of bound heads and publication. The heartbeat reads a private grant.
  Status CheckGrant() const;
  const kytestore_lease_state_t& Grant() const { return grant_; }
  const std::string& Resource() const { return resource_; }

 private:
  static uint64_t Now();
  void Heartbeat(kytestore_lease_state_t token);
  const Sdk& sdk_;                    // Borrowed through the final ReleaseLease.
  const PeerConnection& peer_;        // Supplies the RS election without synchronous discovery.
  const uint16_t ns_;                 // Business namespace of the writer lock.
  const bool direct_;                 // A singleton publishes through its sole grant, with no slot indirection.
  const std::string directory_;       // Shared slot directory for all shards of this descriptor.
  uint16_t shard_ = 0;                // RS-assigned writer role. Fixed throughout the grant.
  std::string resource_;              // One named lease per descriptor and shard.
  std::map<uint32_t, BlobId> heads_;  // Last committed pointer for each bound bucket, protected by the control mutex.
  const uint32_t ttl_ms_;             // MS grant duration in milliseconds.
  mutable LeaseWindow window_;        // Shared local admission gate for this grant.
  kytestore_lease_state_t grant_{};   // Publisher's token and last confirmed head. Renewal uses a private copy.
  std::mutex mutex_;                  // Protects renewal shutdown only.
  std::condition_variable wake_;      // Interrupts the wait before joining the heartbeat.
  bool stop_ = false;                 // Set before releasing the token.
  std::thread heartbeat_;             // Independent of local database work, recovery and remote file transfers.
};
}  // namespace kytestore::kitecache
