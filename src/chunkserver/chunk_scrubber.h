#pragma once
#include "chunkserver/chunk_repair.h"

namespace kyte::v2::local {
// One scheduler callback, two bounded directory cursors. Known faults need not
// wait for a disk-wide sweep. Owner-local state is independent of chunk count.
class ChunkScrubber {
 public:
  ChunkScrubber(LocalChunkStore& store, MemoryLocalKV& directory, ChunkRepairer* repairer)
      : store_(store), directory_(directory), repairer_(repairer) {}
  Result Tick();
  const ScrubStats& Stats() const { return stats_; }

 private:
  bool Current(const KVRecord& record, ChunkState& live) const;
  Result Inspect(const KVRecord& record);
  Result RepairNext(bool& attempted);
  LocalChunkStore& store_;
  MemoryLocalKV& directory_;
  ChunkRepairer* repairer_;
  std::optional<KVRecord> scanning_;
  size_t cursor_ = 0, limit_ = 0, repair_cursor_ = 0, repair_limit_ = 0;
  const uint64_t started_us_ = kytestore::SystemUtil::MonotonicMicros();
  uint64_t page_ = 0, last_sn_ = 0, last_repair_pass_ = 0;
  bool checked_header_ = false;
  ScrubStats stats_;
};
}  // namespace kyte::v2::local
