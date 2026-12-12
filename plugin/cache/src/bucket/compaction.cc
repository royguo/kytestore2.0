#include <charconv>

#include "bucket/store.h"

namespace kytestore::cache {
Status BucketStore::PlanCompaction(uint32_t l0_trigger, CompactionPlan& plan) {
  plan = {};
  // Deletions affect both families. Pure L0 pressure in the policy CF should never rewrite values.
  if (deleted_) {
    plan = {true, true};
    deleted_ = false;
  } else {
    static const auto property = engine::DB::Properties::kNumFilesAtLevelPrefix + "0";
    for (const auto i : {kData, kPolicy}) {
      std::string files;
      if (!db_->GetProperty(handles_[i], property, &files)) return {KYTESTORE_IO_ERROR, "cannot sample L0"};
      uint64_t count;
      const auto* end = files.data() + files.size();
      const auto [last, ec] = std::from_chars(files.data(), end, count);
      if (ec != std::errc{} || last != end) return {KYTESTORE_CORRUPTION, "invalid L0 file count"};
      (i == kData ? plan.data : plan.policy) = count >= l0_trigger;
    }
  }
  if (plan.Needed()) cursor_.reset();  // Release this iterator's pins on the old files.
  return {};
}

Status BucketStore::Compact(const CompactionPlan& plan, std::atomic<bool>& canceled) {
  // Only the eviction worker calls this method. It pins the DB for this grant, but does not
  // hold the bucket mutex during RocksDB file I/O. Atomic flush keeps data and policy consistent.
  if (!plan.Needed() || canceled) return {};
  auto s = Flush();
  if (!s.ok()) return s;
  engine::CompactRangeOptions options;
  options.canceled = &canceled;
  options.allow_write_stall = true;
  options.bottommost_level_compaction = engine::BottommostLevelCompaction::kForceOptimized;
  for (const auto i : {kData, kPolicy}) {
    if (canceled) break;
    if (i == kData ? !plan.data : !plan.policy) continue;
    auto status = db_->CompactRange(options, handles_[i], nullptr, nullptr);
    if (!status.ok() && !canceled) return EngineStatus(status);
  }
  return {};
}
}  // namespace kytestore::cache
