#include <cassert>
#include <iostream>
#include <thread>

#include "chunkserver/local_chunk.h"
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
  for (std::uint64_t i = 2; i < 100000; ++i) assert(kv.Put(i, {i * 3, ChunkStatus::Writable}).ok());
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
  MemoryLocalKV physical(2);
  ChunkState live{};
  live.unique_id = 9;
  live.options.creation_tag = 777;
  assert(physical.PrepareCreate(33).ok() && physical.Put(22, live).ok());
  kytestore::protocol::ChunkInventoryPage page;
  assert(physical.Inventory({}, 1, page).ok() && page.units.empty() && !page.Done());
  const auto checkpoint = page.cursor;
  physical.CancelCreate(33);
  live.unique_id = 10;
  live.replacement = true;
  assert(physical.Put(33, live).ok());
  assert(physical.Inventory(checkpoint, 1, page).ok() && page.Done());
  assert(page.units.size() == 1 && page.units[0].id == 22 && page.units[0].creation_tag == 777);
  assert(physical.Inventory({}, 2, page).ok() && page.units.size() == 2);
  assert(page.units[0].id == 33 && page.units[0].uid == 10 && !page.units[0].creation_tag);
  auto bytes = page.Encode();
  kytestore::protocol::ChunkInventoryPage decoded;
  assert(kytestore::protocol::ChunkInventoryPage::Decode(bytes, {}, 2, decoded) && decoded.units.size() == 2);
  bytes.resize(bytes.size() - 1);
  assert(!kytestore::protocol::ChunkInventoryPage::Decode(bytes, {}, 2, decoded));
  assert(physical.Inventory({}, 129, page).code == Code::kInvalidArgument);
  std::cout << "PASS owner confinement, growth, stable snapshot high-watermark, versions\n";
  return 0;
}
}  // namespace kytestore::tests::localkv
