#include "kyte/local_chunk.h"
#include <cassert>
#include <thread>
#include <iostream>
namespace kytestore::tests::localkv {
using namespace kyte::v2::local;
static void WrongOwner(MemoryLocalKV* kv) {
  ChunkState state;
  assert(kv->Get(1, state).code == Code::kInvalidArgument);
  assert(kv->Put(1, {999, ChunkStatus::Writable}).code == Code::kInvalidArgument);
  std::size_t cursor = 0;
  std::vector<KVRecord> records;
  assert(kv->CopyBatch(cursor, 1, 1, records).code == Code::kInvalidArgument);
}

int Entry(int, char**) {
  MemoryLocalKV kv(1);
  assert(kv.Put(1, {9, ChunkStatus::Writable}).ok());
  std::thread other(WrongOwner, &kv);
  other.join();
  ChunkState state;
  assert(kv.Get(1, state).ok() && state.length == 9);
  const auto limit = kv.SnapshotLimit();
  for (std::uint64_t i = 2; i < 100000; ++i)
    assert(kv.Put(i, {i * 3, ChunkStatus::Writable}).ok());
  std::size_t cursor = 0;
  std::vector<KVRecord> batch;
  assert(kv.CopyBatch(cursor, limit, 256, batch).ok());
  assert(cursor == 1 && batch.size() == 1 && batch[0].id == 1);
  assert(kv.Put(1, {10, ChunkStatus::BrokenReadOnly}).ok());
  cursor = 0;
  assert(kv.CopyBatch(cursor, 1, 1, batch).ok());
  assert(batch[0].state.length == 10 && batch[0].state.status == ChunkStatus::BrokenReadOnly);
  assert(batch[0].version == 2);
  assert(kv.CopyBatch(cursor, 0, 1, batch).code == Code::kInvalidArgument);
  assert(kv.CopyBatch(cursor, limit, 0, batch).code == Code::kInvalidArgument);
  cursor = 0;
  std::size_t total = 0;
  while (cursor != kv.SnapshotLimit()) {
    assert(kv.CopyBatch(cursor, kv.SnapshotLimit(), 17, batch).ok());
    for (const auto& r : batch) {
      assert(kv.Get(r.id, state).ok() && state.length == r.state.length);
    }
    total += batch.size();
  }
  assert(total == 99999);
  std::cout << "PASS owner confinement, growth, stable snapshot high-watermark, versions\n";
  return 0;
}
}  // namespace kytestore::tests::localkv
