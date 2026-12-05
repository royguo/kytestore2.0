#include <cassert>

#include "protocol/chunk_inventory.h"

namespace kytestore::tests::inventory_page_fault {
using protocol::ChunkInventoryPage;
using protocol::InventoryCursor;

int Entry(int, char**) {
  const InventoryCursor from{72, UINT64_MAX - 3, UINT64_MAX};
  const ChunkInventoryPage complete{{72, UINT64_MAX, UINT64_MAX}, {{8, 11, 0, 1}, {9, 12, 31, 0}}};
  const ChunkInventoryPage last_good{{9, 1, 2}, {{57, 43, 100, 1}}};
  const auto bytes = complete.Encode();
  auto out = last_good;
  auto reject = [&](const std::string& wire, InventoryCursor cursor = {}, unsigned limit = 3) {
    assert(!ChunkInventoryPage::Decode(wire, cursor, limit, out));
    assert(out.Encode() == last_good.Encode());
  };
  for (size_t n = 0; n < bytes.size(); ++n)
    if (!ChunkInventoryPage::ValidSize(n, 3)) reject(bytes.substr(0, n), from);
  reject(bytes, from, 0);
  reject(bytes, from, ChunkInventoryPage::kMaxSlots + 1);
  reject(bytes, from, 2);
  reject(bytes, {73, from.position, from.ceiling});
  reject(bytes, {72, from.position, from.ceiling - 1});
  reject(bytes, {0, 1, 0});
  for (auto invalid : {InventoryCursor{0, 0, 0}, {72, UINT64_MAX, 0}, {72, UINT64_MAX - 1, UINT64_MAX}}) {
    auto page = complete;
    page.cursor = invalid;
    reject(page.Encode(), from);
  }
  auto bad = complete;
  bad.units.back().uid = 0;
  reject(bad.Encode(), from);
  bad = complete;
  bad.units.back().profile = 2;  // Reserved lifecycle bit.
  reject(bad.Encode(), from);
  auto high_bits = bytes;
  high_bits[high_bits.size() - 8] = 1;
  reject(high_bits, from);
  assert(ChunkInventoryPage::Decode(bytes, from, 3, out) && out.Done() && out.Encode() == bytes);
  // A caller already at the ceiling can receive an empty final page, including at UINT64_MAX.
  auto done = complete;
  done.units.clear();
  assert(ChunkInventoryPage::Decode(done.Encode(), from, 3, out) && out.Done() && out.units.empty());
  assert(ChunkInventoryPage::Decode(done.Encode(), done.cursor, 1, out) && out.Done());
  return 0;
}
}  // namespace kytestore::tests::inventory_page_fault
