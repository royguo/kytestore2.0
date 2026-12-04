#pragma once

#include <algorithm>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "kytestore/client/chunk_profile.h"

namespace kytestore::protocol {
// A cursor is valid only for the directory incarnation and slot ceiling returned by the first page.
struct InventoryCursor {
  uint64_t incarnation = 0;  // Random CS directory identity, zero starts a new walk.
  uint64_t position = 0;     // First directory slot to examine.
  uint64_t ceiling = 0;      // Exclusive slot bound captured at the start of the walk.
  bool Valid() const { return incarnation ? position <= ceiling : !position && !ceiling; }
  bool operator==(const InventoryCursor&) const = default;
};

struct InventoryUnit {
  uint64_t id = 0;            // Local physical Chunk ID.
  uint64_t uid = 0;           // Local incarnation observed in this directory slot.
  uint64_t creation_tag = 0;  // Original creation proof, zero for unmanaged or replacement instances.
  uint32_t profile = 0;       // Immutable Create flags, including the layout and physical shard ordinal.
};

struct ChunkInventoryPage {
  static constexpr unsigned kMaxSlots = 128;
  static constexpr size_t kHeaderBytes = 24, kUnitBytes = 32;
  InventoryCursor cursor;            // Next slot, equal to ceiling when the walk is complete.
  std::vector<InventoryUnit> units;  // Committed, logically live directory entries visited by this page.
  bool Done() const { return cursor.position == cursor.ceiling; }
  bool Valid(const InventoryCursor& from, uint32_t limit) const {
    if (!limit || limit > kMaxSlots || !from.Valid() || !cursor.incarnation || !cursor.Valid() ||
        (from.incarnation && (cursor.incarnation != from.incarnation || cursor.ceiling != from.ceiling)) ||
        from.position > cursor.ceiling)
      return false;
    const auto slots = std::min<uint64_t>(limit, cursor.ceiling - from.position);
    return cursor.position == from.position + slots && units.size() <= slots;
  }
  static bool ValidSize(uint64_t bytes, uint64_t limit) {
    return limit <= kMaxSlots && bytes >= kHeaderBytes && bytes <= kHeaderBytes + kUnitBytes * limit &&
           (bytes - kHeaderBytes) % kUnitBytes == 0;
  }
  std::string Encode() const {
    std::string body;
    body.reserve(kHeaderBytes + kUnitBytes * units.size());
    auto word = [&](uint64_t v) {
      for (int shift = 56; shift >= 0; shift -= 8) body.push_back(char(v >> shift));
    };
    word(cursor.incarnation);
    word(cursor.position);
    word(cursor.ceiling);
    for (const auto& u : units) {
      word(u.id);
      word(u.uid);
      word(u.creation_tag);
      word(u.profile);
    }
    return body;
  }
  static bool Decode(std::string_view body, const InventoryCursor& from, uint32_t limit, ChunkInventoryPage& out) {
    if (!ValidSize(body.size(), limit)) return false;
    auto word = [&]() {
      uint64_t v = 0;
      for (unsigned char c : body.substr(0, 8)) v = v << 8 | c;
      body.remove_prefix(8);
      return v;
    };
    ChunkInventoryPage page;
    page.cursor = {word(), word(), word()};
    page.units.reserve(body.size() / kUnitBytes);
    while (!body.empty()) {
      InventoryUnit u{word(), word(), word()};
      const auto flags = word();
      client::ChunkCreateProfile profile;
      if (!u.uid || !profile.SetFlags(flags)) return false;
      u.profile = static_cast<uint32_t>(flags);
      page.units.push_back(u);
    }
    if (!page.Valid(from, limit)) return false;
    out = std::move(page);
    return true;
  }
};
}  // namespace kytestore::protocol
