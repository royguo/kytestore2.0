#include "bucket/publisher.h"

#include <rocksdb/listener.h>

#include <atomic>
#include <cstdio>

namespace kytestore::cache {
class Publisher::Events final : public engine::EventListener {
 public:
  explicit Events(const BucketResources& resources) : compactions_(resources.compactions) {}

  void OnFlushCompleted(engine::DB*, const engine::FlushJobInfo& info) override {
    if (info.flush_reason != engine::FlushReason::kManualFlush && info.flush_reason != engine::FlushReason::kShutDown)
      changed_ = true;
  }

  void OnCompactionCompleted(engine::DB*, const engine::CompactionJobInfo& info) override {
    if (!info.status.ok()) return;
    ++*compactions_;
    changed_ = true;
  }

  void OnBackgroundError(engine::BackgroundErrorReason, engine::Status*) override { RequestFlush(); }

  void RequestFlush() { flush_ = true; }
  void Schedule() { changed_ = true; }
  bool Pending() const { return changed_ || flush_; }
  bool TakeChange() { return changed_.exchange(false); }
  bool TakeFlush() { return flush_.exchange(false); }

 private:
  const std::shared_ptr<std::atomic<uint64_t>> compactions_;  // Shared across this writer's grants.
  std::atomic<bool> changed_{false};  // Native file changes, independent of the logical KV revision.
  std::atomic<bool> flush_{false};    // An idle delete batch or failed native job needs a flush or recovery.
};

Publisher::Publisher(const Sdk& sdk, const Options& o, const std::string& identity, uint32_t bucket,
                     Ownership& ownership, const BucketResources& resources)
    : events_(std::make_shared<Events>(resources)),
      bucket_(bucket),
      ownership_(ownership),
      files_(sdk, o, identity + "/" + std::to_string(bucket), bucket) {}

void Publisher::RequestFlush() { events_->RequestFlush(); }

bool Publisher::Pending() { return events_->Pending(); }

Status Publisher::Open(const Options& options, const BucketResources& resources, bool clean,
                       std::unique_ptr<BucketStore>& out) {
  const auto head = ownership_.Head(bucket_);
  // With no committed head the first Put needs only an in-memory control directory and MemTables.
  auto fresh = std::make_unique<BucketStore>(options.capacity_bytes);
  bool restore = !clean && head.low;
  Status s;
  if (restore) {
    s = files_.Prepare(*fresh, head);
    if (s.ok()) s = fresh->Open(events_, true, options, &resources);
    if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_NOT_FOUND || s.code == KYTESTORE_CRC_FAILED) {
      // A transient IO failure must never erase a remote DB.
      std::fprintf(stderr, "kytestore-cache bucket=%s unusable remote files, opening empty: %s\n",
                   ownership_.Resource().c_str(), s.message.c_str());
      fresh = std::make_unique<BucketStore>(options.capacity_bytes);
      restore = false;
    }
  }
  if (!restore) {
    s = files_.Prepare(*fresh);
    if (s.ok()) s = fresh->Open(events_, false, options, &resources);
    if (s.ok() && (clean || head.low)) s = files_.Publish(*fresh, ownership_);
  }
  if (!s.ok()) return s;
  if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
  if (head.low || clean) collect_ = !files_.Collect(ownership_);
  if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
  out = std::move(fresh);
  return {};
}

Status Publisher::Publish(BucketStore& store, std::mutex& local, bool manual) {
  // Take notifications before the snapshot. A completion racing publication leaves another
  // notification even if an explicit Flush has already covered every logical revision.
  const bool changed = events_->TakeChange();
  const bool requested = events_->TakeFlush();
  bool barrier;
  uint64_t revision = 0;
  {
    std::lock_guard lock(local);
    if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
    barrier = requested || (manual && store.Changed());
    if (!barrier && !changed) return {};
    if (barrier)
      revision = store.BeginFlush();
    else
      store.ReleaseCursor();
  }
  if (barrier) {
    auto s = store.Flush();
    if (!s.ok()) {
      if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_IO_ERROR)
        ownership_.Revoke();
      else
        RequestFlush();
      return s;
    }
  }
  auto s = files_.Publish(store, ownership_);
  if (!ownership_.Live()) return s.ok() ? Status{KYTESTORE_CONFLICT} : s;
  if (!s.ok()) events_->Schedule();
  if (s.ok() && barrier) {
    std::lock_guard lock(local);
    store.Published(revision);  // A newer Put, Delete or promotion still needs its own barrier.
  }
  collect_ = true;
  return s;
}

void Publisher::Collect() noexcept {
  if (!files_.Retired() && !collect_) return;
  if (!ownership_.Live()) return;
  collect_ = true;
  try {
    collect_ = !files_.Collect(ownership_);
  } catch (const std::bad_alloc&) {
    // Cleanup is best effort. It cannot invalidate an acknowledged publication.
  }
}
}  // namespace kytestore::cache
