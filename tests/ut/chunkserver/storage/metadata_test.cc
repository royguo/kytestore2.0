#include <cassert>
#include <iostream>

#include "chunkserver/local_chunk.h"
#include "common/memory_budget.h"
#include "ut/common/chunk_instance.h"

namespace kytestore::tests::metadata {
using namespace kyte::v2::local;
class MetadataTest {
 public:
  class Storage final : public ChunkFS {
   public:
    unsigned creates = 0;
    bool fail = true;
    Result Create(ChunkObjectKey, ChunkCreateProfile, uint64_t) override {
      ++creates;
      return fail ? Result{Code::kIoError, {}} : Result{};
    }
    Result ReadPage(ChunkObjectKey, uint64_t, Page&, IoTrace*) override { return {}; }
    Result WritePage(ChunkObjectKey, uint64_t, const Page&, IoTrace*) override { return {}; }
  };
  static void Reservations() {
    MetadataBudget budget({2, 1ULL << 20});
    {
      MemoryLocalKV kv(0, &budget);
      ChunkState state;
      assert(kv.PrepareCreate(1).ok() && kv.PrepareCreate(2).ok());
      assert(kv.Get(1, state).code == Code::kBusy);
      assert(kv.PrepareCreate(1).code == Code::kBusy);
      assert(kv.PrepareCreate(3).code == Code::kMetadataLimitExceeded);
      size_t cursor = 0;
      std::vector<KVRecord> batch;
      assert(kv.CopyBatch(cursor, kv.SnapshotLimit(), 8, batch).ok() && batch.empty());
      kv.CancelCreate(1);
      kv.CancelCreate(1);
      assert(kv.PrepareCreate(3).ok() && kv.SnapshotLimit() == 2);
      assert(kv.Put(2, {7}).ok() && kv.Put(3, {9, ChunkStatus::LogicalDeleted}).ok());
      kv.CancelCreate(2);  // Published records cannot be cancelled.
      assert(kv.Put(4, {}).code == Code::kMetadataLimitExceeded);
      assert(kv.Put(2, {8}).ok());
      auto m = kv.Metadata();
      assert(m.records == 2 && !m.preparing && m.states[0] == 1 && m.states[3] == 1);
      assert(m.bytes <= m.byte_limit && m.peak_bytes <= m.byte_limit);
      cursor = 0;
      assert(kv.CopyBatch(cursor, 2, 8, batch).ok() && batch.size() == 2);
    }
    assert(budget.Snapshot().bytes == 0);
  }
  static void AllocationLimits() {
    MetadataBudget budget({10000, 16384});
    {
      MemoryLocalKV kv(0, &budget);
      uint64_t count = 0;
      while (kv.Put(count, {}).ok()) ++count;
      assert(count > 0 && count < 10000);
      assert(kv.Put(count, {}).code == Code::kMetadataLimitExceeded);
      assert(kv.Put(0, {1, ChunkStatus::Sealed}).ok());
      assert(kv.Metadata().records == count && kv.Metadata().preparing == 0);
      assert(budget.Snapshot().peak_bytes <= 16384);
    }
    assert(budget.Snapshot().bytes == 0);
    MetadataBudget roomy({100, 1ULL << 20});
    MemoryLocalKV kv(0, &roomy);
    assert(kv.PrepareCreate(1).ok());
    const auto before = kytestore::memory::GetBudgetSnapshot();
    assert(kytestore::memory::SetBudgetLimit(before.used));
    const auto committed = kv.Put(1, {12});  // Publishing a prepared entry allocates nothing.
    const auto failed = kv.PrepareCreate(2);
    assert(kytestore::memory::SetBudgetLimit(0));
    assert(committed.ok() && failed.code == Code::kOutOfMemory);
    assert(kv.Metadata().records == 1 && !kv.Metadata().preparing);
  }
  static void BeforePhysicalCreate() {
    MetadataBudget budget({1, 1ULL << 20});
    MemoryLocalKV kv(0, &budget);
    Storage storage;
    LocalChunkStore store(kv, storage);
    for (unsigned i = 0; i < 100; ++i) assert(store.Create(i).code == Code::kIoError);
    assert(kv.Metadata().records == 0 && kv.Metadata().preparing == 0 && kv.SnapshotLimit() == 1);
    storage.fail = false;
    assert(store.Create(200).ok());
    const auto calls = storage.creates;
    assert(store.Create(201).code == Code::kMetadataLimitExceeded && storage.creates == calls);
    assert(store.Append(200, kytestore::tests::ObservedUid(store, 200), 0, "data").ok());
  }
  static void RepairRangeBudget() {
    DamageInfo damage;
    for (size_t i = 0; i < DamageInfo::kMaxRanges; ++i)
      for (uint64_t page = 0; page < 3; ++page) damage.AddPage(4 * i + page);
    const auto full = damage;
    assert(damage.RemovePages({1, 1}).code == Code::kMetadataLimitExceeded && damage == full);
    assert(damage.RemovePages({2, 3}).code == Code::kConflict && damage == full);
    assert(damage.RemovePages({4, 3}).ok());
    assert(damage.RemovePages({1, 1}).ok() && damage.count == DamageInfo::kMaxRanges);
    assert((damage.pages[0] == DamageInfo::Range{0, 1} && damage.pages[1] == DamageInfo::Range{2, 1}));
  }
};
int Entry(int, char**) {
  MetadataTest::Reservations();
  MetadataTest::AllocationLimits();
  MetadataTest::BeforePhysicalCreate();
  MetadataTest::RepairRangeBudget();
  std::cout
      << "PASS metadata count/bytes, reserved Create, rollback/reuse, global OOM and allocation-free publication\n";
  return 0;
}
}  // namespace kytestore::tests::metadata
