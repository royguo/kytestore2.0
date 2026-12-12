#include "bucket/bucket.h"

#include <algorithm>
#include <cstdio>

namespace kytestore::cache {
static constexpr std::string_view kPeerGet = "KCG1";
static constexpr std::string_view kPeerExist = "KCE1";
Bucket::Bucket(const Sdk& sdk, const PeerConnection& peer, const Options& o, std::string identity)
    : peer_(peer),
      options_(o),
      ownership_(sdk, peer, o, "cache-bucket/" + identity + "/0"),
      publisher_(sdk, o, identity + "/0", ownership_) {}

Status Bucket::Start(uint64_t id) {
  sdk_id_ = id;
  if (options_.peer.read_only) return {};
  // The elected writer eagerly restores during Initialize. Other writable peers wait in standby.
  // Clean start must own the bucket immediately and must never repeat after losing a grant.
  const bool clean = options_.recovery_policy == RecoveryPolicy::kCleanStart;
  {
    std::lock_guard lock(control_);
    auto s = Activate(clean);
    if (!s.ok() && (clean || s.code != KYTESTORE_BUSY)) return s;
  }
  worker_ = std::thread(&Bucket::Maintain, this);
  return {};
}

Bucket::~Bucket() { Stop(); }

void Bucket::Stop() {
  if (stopping_.exchange(true)) return;
  publisher_.Wake();
  if (worker_.joinable()) worker_.join();
  std::lock_guard lock(control_);
  TryPublish(true);
  publisher_.Collect();
  Retire();
}

Status Bucket::Activate(bool clean) {
  auto s = ownership_.Acquire(sdk_id_);
  if (!s.ok()) return s;
  std::unique_ptr<BucketStore> fresh;
  try {
    s = publisher_.Open(options_, clean, fresh);
    if (s.ok()) {
      std::lock_guard lock(local_);
      if (!stopping_ && ownership_.Live()) {
        store_ = std::move(fresh);
        return {};
      }
      s.code = KYTESTORE_CONFLICT;
    }
  } catch (...) {
    ownership_.Release();
    throw;
  }
  ownership_.Release();
  return s;
}

void Bucket::Retire() {
  std::unique_ptr<BucketStore> old;
  {
    std::lock_guard lock(local_);
    ownership_.Revoke();
    old = std::move(store_);
  }
  // Neither the join, ReleaseLease nor RocksDB shutdown can delay foreground admission.
  ownership_.Release();
}

Status Bucket::Apply(Operation op, std::string_view key, std::string_view value, uint64_t ttl, std::string& result) {
  std::lock_guard lock(local_);
  if (options_.peer.read_only) return {KYTESTORE_UNSUPPORTED};
  if (stopping_) return {KYTESTORE_UNAVAILABLE};
  if (!store_) return {KYTESTORE_BUSY, "bucket is in standby or recovery"};
  if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
  try {
    Status s;
    const bool read = op == Operation::Get || op == Operation::Exist;
    std::string output;
    switch (op) {
      case Operation::Put:
        s = store_->Put(key, value, ttl);
        break;
      case Operation::Get:
        s = store_->Get(key, output);
        break;
      case Operation::Delete:
        s = store_->Delete(key);
        break;
      case Operation::Exist: {
        bool found = false;
        s = store_->Exist(key, found);
        if (s.ok()) output = found ? "1" : "0";
        break;
      }
      case Operation::Touch:
        s = store_->Touch(key, ttl);
        break;
    }
    if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_IO_ERROR) {
      ownership_.Revoke();
      publisher_.Wake();
      return s;
    }
    // Retirement cannot replace the store under local_. Check again in case execution paused inside RocksDB.
    if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
    if (s.ok() && read) result.swap(output);
    return s;
  } catch (const std::bad_alloc&) {
    ownership_.Revoke();
    publisher_.Wake();
    return {KYTESTORE_OUT_OF_MEMORY};
  }
}

Status Bucket::Handle(std::string_view request, std::string& result) {
  if (request.starts_with(kPeerGet)) return Apply(Operation::Get, request.substr(kPeerGet.size()), {}, 0, result);
  if (request.starts_with(kPeerExist)) return Apply(Operation::Exist, request.substr(kPeerExist.size()), {}, 0, result);
  return {KYTESTORE_PROTOCOL_ERROR};
}
Status Bucket::Read(Operation op, std::string_view key, std::string& result) try {
  if (!options_.peer.read_only) return Apply(op, key, {}, 0, result);
  uint64_t owner = 0;
  auto s = peer_.CachedOwner(0, owner);
  if (!s.ok()) return s;
  std::string request(op == Operation::Get ? kPeerGet : kPeerExist);
  s = peer_.Call(owner, request.append(key), result);
  // A failed connection to a former writer cannot be treated as a key miss. Only reads use this path.
  if (s.code == KYTESTORE_OUTCOME_UNKNOWN) return {KYTESTORE_UNAVAILABLE, "peer read interrupted", s.cause_code};
  return s;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

Status Bucket::Flush() {
  if (options_.peer.read_only) return {KYTESTORE_UNSUPPORTED};
  std::lock_guard lock(control_);
  if (!store_ || stopping_) return {KYTESTORE_BUSY};
  try {
    auto s = publisher_.Publish(*store_, local_, true);
    if (!ownership_.Live()) publisher_.Wake();
    return s;
  } catch (const std::bad_alloc&) {
    ownership_.Revoke();
    publisher_.Wake();
    return {KYTESTORE_OUT_OF_MEMORY};
  }
}

void Bucket::TryPublish(bool manual) {
  if (!store_ || !ownership_.Live()) return;
  Status s;
  try {
    s = publisher_.Publish(*store_, local_, manual);
  } catch (const std::bad_alloc&) {
    ownership_.Revoke();
    s.code = KYTESTORE_OUT_OF_MEMORY;
  }
  if (!s.ok())
    std::fprintf(stderr, "kytestore-cache flush=%s bucket=%s status=%d %s\n", manual ? "close" : "native",
                 ownership_.Resource().c_str(), s.code, s.message.c_str());
}

void Bucket::Maintain() {
  const uint32_t tick = options_.peer.lease_ms ? std::min(250u, options_.peer.lease_ms / 3) : 250;
  while (!stopping_) {
    const bool pending = publisher_.Wait(tick);
    std::lock_guard lock(control_);
    if (stopping_) return;
    if (store_ && !ownership_.Live()) Retire();
    if (store_) {
      if (pending) TryPublish(false);
      publisher_.Collect();
      continue;
    }
    // A fresh grant always restores the published directory, never a former owner's private MemTables.
    try {
      auto s = Activate(false);
      if (!s.ok() && s.code != KYTESTORE_BUSY && s.code != KYTESTORE_CLOSED && s.code != KYTESTORE_UNAVAILABLE)
        std::fprintf(stderr, "kytestore-cache acquire bucket=%s status=%d %s\n", ownership_.Resource().c_str(), s.code,
                     s.message.c_str());
    } catch (const std::exception& e) {
      std::fprintf(stderr, "kytestore-cache acquire bucket=%s %s\n", ownership_.Resource().c_str(), e.what());
    }
  }
}
}  // namespace kytestore::cache
