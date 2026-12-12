#include "bucket/publisher.h"

#include <rocksdb/listener.h>

#include <atomic>
#include <cstdio>

#include "bucket/recovery.h"

namespace kytestore::kitecache {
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

  void OnBackgroundError(engine::BackgroundErrorReason reason, engine::Status* error) override {
    // Never destroy the engine from a RocksDB callback. The shard controller joins its background
    // jobs before replacing a corrupt input set. Transfer failures of new outputs remain retryable.
    if (reason == engine::BackgroundErrorReason::kCompaction && error) {
      if (error->IsCorruption()) damaged_ = true;
      // Multiple CF paths disable RocksDB's local free-space monitor. An unpublished output can
      // run out of remote space without losing its inputs. Leave only this soft error off the
      // DB-wide stop flag so the native picker can requeue the failed job with its normal backoff.
      if (error->IsNoSpace() && error->severity() == engine::Status::Severity::kSoftError) {
        *error = engine::Status::OK();
        return;
      }
    }
    RequestFlush();
  }

  bool Damaged() const { return damaged_; }
  void Quarantine() { damaged_ = true; }
  void Restored() { damaged_ = false; }

  void RequestFlush() { flush_ = true; }
  void Schedule() { changed_ = true; }
  bool Pending() const { return changed_ || flush_ || damaged_; }
  bool TakeChange() { return changed_.exchange(false); }
  bool TakeFlush() { return flush_.exchange(false); }

 private:
  const std::shared_ptr<std::atomic<uint64_t>> compactions_;  // Shared across this writer's grants.
  std::atomic<bool> damaged_{false};  // Stop admission until a replacement head has been fenced and installed.
  std::atomic<bool> changed_{false};  // Native file changes, independent of the logical KV revision.
  std::atomic<bool> flush_{false};    // An idle delete batch or failed native job needs a flush or recovery.
};

Publisher::Publisher(const Sdk& sdk, const KiteCacheOptions& o, const std::string& identity, uint32_t bucket,
                     Ownership& ownership, const BucketResources& resources)
    : events_(std::make_shared<Events>(resources)),
      bucket_(bucket),
      ownership_(ownership),
      files_(sdk, o, identity + "/" + std::to_string(bucket), bucket) {}

void Publisher::RequestFlush() { events_->RequestFlush(); }

bool Publisher::Pending() { return events_->Pending(); }
bool Publisher::Damaged() const { return events_->Damaged(); }
void Publisher::Quarantine() { events_->Quarantine(); }
void Publisher::Restored() { events_->Restored(); }

Status Publisher::Open(const KiteCacheOptions& options, const BucketResources& resources, bool clean,
                       std::unique_ptr<BucketStore>& out) {
  const auto head = ownership_.Head(bucket_);
  // With no committed head the first Put needs only an in-memory control directory and MemTables.
  auto fresh = std::make_unique<BucketStore>(options.capacity_bytes);
  bool restore = !clean && head.low;
  Status s;
  if (restore) {
    s = files_.Prepare(*fresh, head);
    if (s.ok()) s = fresh->Open(events_, true, options, &resources);
    if (ConfirmedFileLoss(s)) {
      // Reopen the head and resolve immutable objects again. A single bad placement response or
      // short read during recovery is insufficient evidence to replace a published directory.
      fresh = std::make_unique<BucketStore>(options.capacity_bytes);
      s = files_.Prepare(*fresh, head);
      if (s.ok()) s = fresh->Open(events_, true, options, &resources);
    }
    if (ConfirmedFileLoss(s)) {
      // A transient IO failure must never erase a remote DB.
      std::fprintf(stderr, "kitecache bucket=%u lease=%s unusable remote files, opening empty: %s\n", bucket_,
                   ownership_.Resource().c_str(), s.message.c_str());
      fresh = std::make_unique<BucketStore>(options.capacity_bytes);
      restore = false;
    }
  }
  if (!restore) {
    s = files_.Prepare(*fresh);
    if (s.ok()) s = fresh->Open(events_, false, options, &resources);
    if (s.ok() && (clean || head.low)) s = files_.Publish(*fresh, ownership_, true);
  }
  if (!s.ok()) return s;
  if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
  if (head.low || clean) collect_ = !files_.Collect(ownership_);
  if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
  if (!restore && !clean && head.low) ++resources.rebuilds;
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
      RequestFlush();
      return s;
    }
  }
  if (Damaged()) return {KYTESTORE_UNAVAILABLE, "bucket recovery pending"};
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
}  // namespace kytestore::kitecache
