#include "bucket/publisher.h"

#include <rocksdb/listener.h>

#include <chrono>
#include <cstdio>

namespace kytestore::cache {
class Publisher::Events final : public engine::EventListener {
 public:
  void OnFlushCompleted(engine::DB*, const engine::FlushJobInfo& info) override {
    if (info.flush_reason != engine::FlushReason::kManualFlush && info.flush_reason != engine::FlushReason::kShutDown)
      Signal(true);
  }
  void Signal(bool flushed = false) {
    std::lock_guard lock(mutex_);
    flushed_ |= flushed;
    pending_ = true;
    wake_.notify_one();
  }
  bool Wait(uint32_t timeout_ms) {
    std::unique_lock lock(mutex_);
    wake_.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&] { return pending_; });
    pending_ = false;
    return std::exchange(flushed_, false);
  }

 private:
  std::mutex mutex_;              // Independent of the publisher and local store locks.
  std::condition_variable wake_;  // Wakes on native flush, shutdown or retirement.
  bool flushed_ = false;          // A native flush requires capture. A GC-only wake must not trigger publication.
  bool pending_ = false;          // Multiple notifications can share one native file capture.
};

Publisher::Publisher(const Sdk& sdk, const Options& o, const std::string& identity, Ownership& ownership)
    : events_(std::make_shared<Events>()), ownership_(ownership), files_(sdk, o, identity) {}

void Publisher::Wake() { events_->Signal(); }
bool Publisher::Wait(uint32_t timeout_ms) { return events_->Wait(timeout_ms); }

Status Publisher::Open(const Options& options, bool clean, std::unique_ptr<BucketStore>& out) {
  collect_ = false;
  const auto head = ownership_.Grant().head;
  auto fresh = std::make_unique<BucketStore>(options.capacity_bytes);
  bool restore = !clean && head.low;
  Status s;
  if (restore) {
    s = files_.Restore(*fresh, head);
    if (s.ok()) s = fresh->Open(events_, true, options);
    if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_NOT_FOUND || s.code == KYTESTORE_CRC_FAILED) {
      // A transient IO failure must never erase a remote DB.
      std::fprintf(stderr, "kytestore-cache bucket=%s unusable remote files, opening empty: %s\n",
                   ownership_.Resource().c_str(), s.message.c_str());
      fresh = std::make_unique<BucketStore>(options.capacity_bytes);
      restore = false;
    }
  }
  if (!restore) {
    s = fresh->Open(events_, false, options);
    if (s.ok() && (clean || head.low)) s = files_.Publish(*fresh, ownership_);
  }
  if (!s.ok()) return s;
  if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
  files_.Collect(ownership_.Resource(), ownership_.Grant());
  if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
  out = std::move(fresh);
  return {};
}

Status Publisher::Publish(BucketStore& store, std::mutex& local, bool manual) {
  uint64_t barrier = 0;
  {
    std::lock_guard lock(local);
    if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
    if (!store.Changed()) return {};
    if (manual) barrier = store.BeginFlush();
  }
  // Only the explicit barrier forces both CFs to disk. A native event covers already sealed files.
  // GetLiveFilesStorageInfo captures a consistent MANIFEST prefix. Native file deletion stays disabled
  // until the immutable files have been copied, even if a concurrent compaction replaces them.
  if (manual) {
    auto s = store.Flush();
    if (!s.ok()) {
      ownership_.Revoke();
      return s;
    }
  }
  auto s = files_.Publish(store, ownership_);
  if (!ownership_.Live()) return s.ok() ? Status{KYTESTORE_CONFLICT} : s;
  if (s.ok() && manual) {
    std::lock_guard lock(local);
    store.Published(barrier);  // A newer Put, Delete or promotion still needs its own barrier.
  }
  // The barrier ends at publication. Cleanup runs in the maintenance worker, outside the caller's wait.
  collect_ = true;
  if (manual) Wake();
  return s;
}

void Publisher::Collect() noexcept {
  if (!collect_ || !ownership_.Live()) return;
  try {
    // The control mutex excludes uploads on this grant. Revalidate the head and fence on every listed page.
    files_.Collect(ownership_.Resource(), ownership_.Grant());
    collect_ = false;
  } catch (const std::bad_alloc&) {
    // Cleanup is best effort. It cannot invalidate an acknowledged publication.
  }
}
}  // namespace kytestore::cache
