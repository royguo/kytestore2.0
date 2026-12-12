#include <rocksdb/sst_partitioner.h>
#include <rocksdb/utilities/table_properties_collectors.h>

#include <algorithm>
#include <new>

#include "bucket/store.h"

namespace kytestore::kitecache {
// RocksDB may regard a value and its tombstone in two one-key SSTs as disjoint internal
// ranges (different sequence numbers). A metadata-only move then keeps both files, even
// in a cold empty bucket. For that case require a real merge, preserving normal SST sizing.
class SingleKeyPartitioner final : public engine::SstPartitioner {
 public:
  const char* Name() const override { return "KiteCacheSingleKey"; }
  engine::PartitionerResult ShouldPartition(const engine::PartitionerRequest&) override { return engine::kNotRequired; }
  bool CanDoTrivialMove(const engine::Slice& first, const engine::Slice& last) override { return first != last; }
};

class SingleKeyPartitionerFactory final : public engine::SstPartitionerFactory {
 public:
  const char* Name() const override { return "KiteCacheSingleKeyFactory"; }
  std::unique_ptr<engine::SstPartitioner> CreatePartitioner(const engine::SstPartitioner::Context&) const override {
    return std::unique_ptr<engine::SstPartitioner>(new (std::nothrow) SingleKeyPartitioner());
  }
};

void BucketStore::ConfigureCompaction(const KiteCacheOptions& local, const BucketResources& shared,
                                      engine::ColumnFamilyOptions& data, engine::ColumnFamilyOptions& policy) {
  const auto trigger = static_cast<int>(local.l0_file_trigger);
  for (auto* cf : {&data, &policy}) {
    cf->compaction_style = engine::kCompactionStyleLevel;
    cf->compaction_pri = engine::kMinOverlappingRatio;
    cf->compaction_thread_limiter = shared.limiter;
    cf->level0_file_num_compaction_trigger = trigger;
    // Keep stall thresholds above the configured trigger even for a writer tolerating many L0 files.
    cf->level0_slowdown_writes_trigger = std::max(cf->level0_slowdown_writes_trigger, trigger + 4);
    cf->level0_stop_writes_trigger = std::max(cf->level0_stop_writes_trigger, trigger + 8);
    // File age has no bearing on the expiry of individual keys.
    cf->periodic_compaction_seconds = 0;
    cf->ttl = 0;
  }
  // Mark deletion-heavy data tables, including all-delete flushes below the L0 trigger.
  data.table_properties_collector_factories.push_back(engine::NewCompactOnDeletionCollectorFactory(0, 0, 0.30));
  // Use L1 as the first compaction target. RocksDB skips the partitioner for a direct
  // move to the last level, the default for small DBs with dynamic levels.
  data.level_compaction_dynamic_level_bytes = false;
  data.sst_partitioner_factory = std::make_shared<SingleKeyPartitionerFactory>();
  // A promotion retires one rank and adds two records. Even a single eviction removes both
  // K/ and L/ and writes at most one B/bytes counter. Compact those deletion batches early.
  policy.table_properties_collector_factories.push_back(engine::NewCompactOnDeletionCollectorFactory(0, 0, 0.60));
}
}  // namespace kytestore::kitecache
