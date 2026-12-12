#include "bucket/bucket.h"

#include <rocksdb/listener.h>

#include <atomic>
#include <chrono>
#include <cstdio>

namespace kytestore::cache {
static constexpr std::string_view kPeerGet = "KCG1";
static constexpr std::string_view kPeerExist = "KCE1";
static bool Same(BlobId a, BlobId b) { return a.high == b.high && a.low == b.low; }
// File transfer can outlast one grant. Renewal therefore never waits for the bucket mutex.
class Bucket::Heartbeat {
 public:
  Heartbeat(Bucket& bucket, kytestore_lease_state_t grant)
      : thread_([this, &bucket, grant]() mutable {
          std::unique_lock lock(mutex_);
          while (!wake_.wait_for(lock, std::chrono::milliseconds(bucket.lease_ms_ / 3), [&] { return stop_; })) {
            uint64_t owner = 0;
            if (!bucket.Owner(owner).ok() || owner != grant.owner ||
                !bucket.sdk_.RenewLease(bucket.ns_, bucket.resource_, bucket.lease_ms_, grant).ok()) {
              bucket.sdk_.ReleaseLease(bucket.ns_, bucket.resource_, grant);
              return;
            }
          }
        }) {}
  ~Heartbeat() {
    {
      std::lock_guard lock(mutex_);
      stop_ = true;
    }
    wake_.notify_one();
    thread_.join();
  }

 private:
  std::mutex mutex_;              // Protects stop_ and the timed wait.
  std::condition_variable wake_;  // Stops renewal before release or reuse of the grant.
  bool stop_ = false;             // Set by the owning bucket during teardown.
  std::thread thread_;            // Borrows the bucket only until this guard is destroyed.
};
// Never wait for the bucket mutex inside a RocksDB callback. A foreground Flush can be holding that mutex.
class Bucket::FlushEvents final : public engine::EventListener {
 public:
  void OnFlushCompleted(engine::DB*, const engine::FlushJobInfo& info) override {
    if (info.flush_reason != engine::FlushReason::kManualFlush && info.flush_reason != engine::FlushReason::kShutDown)
      Signal();
  }
  void Signal() {
    ready_.store(true);
    ready_.notify_one();
  }
  void Wait() {
    ready_.wait(false);
    ready_.store(false);
  }

 private:
  std::atomic<bool> ready_{false};  // Multiple completed flushes can share one file-list read.
};

Bucket::Bucket(const Sdk& sdk, const PluginTopology& topology, const Options& o, std::string identity)
    : sdk_(sdk),
      topology_(topology),
      ns_(ResolveNamespaceId(o.namespace_id)),
      options_(o),
      lease_ms_(o.peer.lease_ms ? o.peer.lease_ms : 9000),
      resource_("cache-bucket/" + identity + "/0"),
      files_(sdk, o, identity + "/0"),
      events_(std::make_shared<FlushEvents>()) {}

Status Bucket::Start(uint64_t id, RecoveryPolicy policy) {
  std::lock_guard lock(mutex_);
  sdk_id_ = id;
  if (options_.peer.read_only) return {};
  worker_ = std::thread(&Bucket::PublishFlushes, this);
  // Clean start is an explicit, one-time action. Reacquiring a lease later must not clear the cache again.
  if (policy == RecoveryPolicy::kBestEffort) return {};
  auto s = OpenLocked(true);
  if (!s.ok()) sdk_id_ = 0;
  return s;
}

Bucket::~Bucket() { Stop(); }

void Bucket::Stop() {
  {
    std::lock_guard lock(mutex_);
    if (stopping_) return;
    stopping_ = true;
  }
  events_->Signal();
  if (worker_.joinable()) worker_.join();
  std::lock_guard lock(mutex_);
  TryFlushLocked(true);
  ReleaseLocked();
}

Status Bucket::Owner(uint64_t& id) const {
  TopologySnapshot snapshot;
  auto s = topology_.List(snapshot);
  if (!s.ok()) return s;
  const auto* owner = snapshot.BucketOwner(0);
  if (!owner) return {KYTESTORE_UNAVAILABLE, "bucket has no live writer"};
  id = owner->sdk_id;
  return {};
}
void Bucket::ReleaseLocked() {
  heartbeat_.reset();
  if (grant_.owner) sdk_.ReleaseLease(ns_, resource_, grant_);
  grant_ = {};
  store_.reset();
}
Status Bucket::OpenLocked(bool clean) {
  if (options_.peer.read_only) return {KYTESTORE_UNSUPPORTED, "read-only cache instance"};
  if (!sdk_id_ || stopping_) return {KYTESTORE_UNAVAILABLE};
  if (store_) return {};
  uint64_t owner = 0;
  auto s = Owner(owner);
  if (!s.ok()) return s;
  if (owner != sdk_id_) return {KYTESTORE_BUSY, "another SDK owns this bucket"};
  kytestore_lease_state_t next{};
  s = sdk_.AcquireLease(ns_, resource_, sdk_id_, lease_ms_, next);
  if (!s.ok()) return s;
  grant_ = next;
  try {
    heartbeat_ = std::make_unique<Heartbeat>(*this, grant_);
  } catch (const std::system_error&) {
    ReleaseLocked();
    return {KYTESTORE_UNAVAILABLE, "cannot start bucket lease renewal"};
  }
  // The descriptor and membership survive a clean start. Only the exclusive writer can replace bucket files.
  auto fresh = std::make_unique<BucketStore>(options_.capacity_bytes);
  bool restore = !clean && next.head.low;
  if (restore) {
    s = files_.Restore(*fresh, next.head);
    if (s.ok()) s = fresh->Open(events_, true, options_);
    if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_NOT_FOUND || s.code == KYTESTORE_CRC_FAILED) {
      // Lost cache data can be replaced. Transient I/O or control-plane failures must never erase a remote DB.
      std::fprintf(stderr, "kytestore-cache bucket=%s unusable remote files, opening empty: %s\n", resource_.c_str(),
                   s.message.c_str());
      fresh = std::make_unique<BucketStore>(options_.capacity_bytes);
      restore = false;
    }
  }
  if (!restore) {
    s = fresh->Open(events_, false, options_);
    if (s.ok() && (clean || next.head.low)) s = files_.Publish(*fresh, resource_, grant_);
  }
  if (!s.ok()) {
    ReleaseLocked();
    return s;
  }
  store_ = std::move(fresh);
  files_.Collect(resource_, grant_);
  return ValidateLocked();
}

Status Bucket::ValidateLocked() {
  kytestore_lease_state_t observed{};
  auto s = sdk_.InspectLease(ns_, resource_, observed);
  if (s.ok() && (observed.owner != grant_.owner || observed.fence != grant_.fence || !Same(observed.head, grant_.head)))
    s = {KYTESTORE_CONFLICT, "cache bucket lease or published head changed"};
  if (!s.ok()) ReleaseLocked();
  return s;
}
Status Bucket::Apply(Operation op, std::string_view key, std::string_view value, uint64_t ttl, std::string& result) {
  std::lock_guard lock(mutex_);
  try {
    auto s = OpenLocked();
    if (!s.ok()) return s;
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
      ReleaseLocked();
      return s;
    }
    // A process can pause past expiry inside any native or Blob operation. Gate hits, misses and mutation ACKs.
    auto valid = ValidateLocked();
    if (!valid.ok()) return valid;
    if (s.ok() && read) result.swap(output);
    return s;
  } catch (const std::bad_alloc&) {
    ReleaseLocked();  // Discard the private DB if local accounting could be out of sync with a WriteBatch.
    return {KYTESTORE_OUT_OF_MEMORY};
  }
}
Status Bucket::Handle(std::string_view request, std::string& result) {
  if (request.starts_with(kPeerGet)) return Apply(Operation::Get, request.substr(kPeerGet.size()), {}, 0, result);
  if (request.starts_with(kPeerExist)) return Apply(Operation::Exist, request.substr(kPeerExist.size()), {}, 0, result);
  return {KYTESTORE_PROTOCOL_ERROR};
}
Status Bucket::Read(const PeerConnection& peer, Operation op, std::string_view key, std::string& result) try {
  if (!options_.peer.read_only) return Apply(op, key, {}, 0, result);
  uint64_t owner = 0;
  auto s = Owner(owner);
  if (!s.ok()) return s;
  std::string request(op == Operation::Get ? kPeerGet : kPeerExist);
  return peer.Call(owner, request.append(key), result);
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}
Status Bucket::FlushLocked(bool manual) {
  if (!store_->Changed()) return ValidateLocked();
  auto s = sdk_.RenewLease(ns_, resource_, lease_ms_, grant_);
  if (s.ok() && manual) s = store_->Flush();
  if (!s.ok()) {
    ReleaseLocked();
    return s;
  }
  s = files_.Publish(*store_, resource_, grant_);
  if (!s.ok()) {
    // A lost publication reply requires a fresh grant. A failed upload can be retried without dropping
    // the working DB as long as the same lease and directory are still confirmed.
    if (s.code == KYTESTORE_OUTCOME_UNKNOWN)
      ReleaseLocked();
    else if (ValidateLocked().ok())
      files_.Collect(resource_, grant_);
    return s;
  }
  // Native flushes can race newer MemTable writes. Only an explicit flush covers all acknowledged operations.
  if (manual) store_->Published();
  files_.Collect(resource_, grant_);
  return {};
}

Status Bucket::Flush() {
  std::lock_guard lock(mutex_);
  try {
    auto s = OpenLocked();
    return s.ok() ? FlushLocked(true) : s;
  } catch (const std::bad_alloc&) {
    ReleaseLocked();
    return {KYTESTORE_OUT_OF_MEMORY};
  }
}

void Bucket::TryFlushLocked(bool manual) {
  if (!store_ || !store_->Changed()) return;
  Status s;
  try {
    s = FlushLocked(manual);
  } catch (const std::bad_alloc&) {
    ReleaseLocked();
    s.code = KYTESTORE_OUT_OF_MEMORY;
  }
  if (!s.ok())
    std::fprintf(stderr, "kytestore-cache flush=%s bucket=%s status=%d %s\n", manual ? "close" : "native",
                 resource_.c_str(), s.code, s.message.c_str());
}

void Bucket::PublishFlushes() {
  for (;;) {
    events_->Wait();
    std::lock_guard lock(mutex_);
    if (stopping_) return;
    TryFlushLocked(false);
  }
}
}  // namespace kytestore::cache
