#include <algorithm>

#include "kyte/meta/blob_validation.h"
#include "kyte/protocol/uaw_redo.h"

namespace kyte::meta {
Status BlobValidation::ValidatePlan(const ChunkPlan& p) {
  const bool ec = IsEc(p.replica_type);
  const unsigned k = p.ec.data_units, m = p.ec.parity_units;
  const size_t count = Slots(p.replica_type, p.ec, p.replica_count);
  if (!count || !p.key.chunk_id || !p.writer_epoch || !p.capacity_bytes || !p.unit_capacity_bytes ||
      p.replicas.size() != count ||
      (ec && (!ValidEc(p.ec, p.replica_type) || p.layout_version != EcLayoutVersion(p.replica_type) ||
              !p.packet_bytes || p.ec.stripe_size_bytes != uint64_t(k) * p.packet_bytes)))
    return {KYTESTORE_PROTOCOL_ERROR, "invalid group geometry"};
  for (size_t i = 0; i < count; ++i) {
    const auto& r = p.replicas[i];
    auto role = !ec ? UnitRole::Replica : i < k ? UnitRole::Data : i < k + m ? UnitRole::Parity : UnitRole::Redo;
    size_t ordinal = !ec || i < k ? i : i < k + m ? i - k : i - k - m;
    if (r.slot != i || r.ordinal != ordinal || r.role != role || !r.unit_chunk_id || !r.target.Valid() ||
        r.endpoint.ip.size() > kytestore::ChunkServerEndpoint::kMaxHostBytes)
      return {KYTESTORE_PROTOCOL_ERROR, "invalid physical unit"};
  }
  return {};
}
unsigned ReadMapInfo::Slots() const noexcept { return BlobValidation::Slots(replica_type, ec, replica_count); }

bool BlobReadMap::Valid(BlobId expected) const noexcept {
  const auto slots = info.Slots();
  if (!slots || (BlobValidation::IsEc(info.replica_type) && !BlobValidation::ValidEc(info.ec, info.replica_type)) ||
      !info.map_version || !BlobValidation::ValidId(expected) || info.blob.high != expected.high ||
      info.blob.low != expected.low || !info.capacity || info.capacity > KYTESTORE_BLOB_MAX_CAPACITY_BYTES ||
      info.first > info.eof || info.eof - info.first > info.capacity || blocks.empty() != (info.first == info.eof))
    return false;
  uint64_t previous = 0;
  bool first = true;
  for (const auto& b : blocks) {
    if (b.groups.empty() || b.groups.size() > ReadMapBlock::kMaxGroups ||
        (&b != &blocks.back() && b.groups.size() != ReadMapBlock::kMaxGroups) ||
        b.chunk_ids.size() != b.groups.size() * slots || b.target_indices.size() != b.chunk_ids.size() ||
        b.unique_ids.size() != b.chunk_ids.size() || b.targets.size() > b.chunk_ids.size())
      return false;
    for (const auto& target : b.targets)
      if (!target.target.Valid() || target.endpoint.ip.size() > kytestore::ChunkServerEndpoint::kMaxHostBytes)
        return false;
    for (const auto& g : b.groups) {
      if (!g.group_id || (first ? g.start != info.first : g.start <= previous) || g.start >= info.eof) return false;
      previous = g.start;
      first = false;
    }
    int last_tail = -1;
    for (const auto& t : b.tails) {
      if (info.replica_type != ReplicaType::EcUaw || t.group_index >= b.groups.size() || t.group_index <= last_tail ||
          !t.placement || !t.epoch || !t.version || t.protected_end <= t.parity_prefix ||
          t.protected_end - t.parity_prefix >= info.ec.stripe_size_bytes ||
          t.parity_prefix % info.ec.stripe_size_bytes ||
          !protocol::UawRedo::ValidWindow(info.ec, t.redo_start, t.redo_end) || t.digest == Digest{})
        return false;
      last_tail = t.group_index;
    }
    for (size_t i = 0; i < b.chunk_ids.size(); ++i)
      if (!b.chunk_ids[i] || !b.unique_ids[i] || b.target_indices[i] >= b.targets.size()) return false;
  }
  return true;
}

size_t ReadSlice::Position(kytestore::EcLayout ec, uint64_t local, uint64_t available) noexcept {
  offset = local;
  length = available;
  if (!ec.data_units) return 0;
  const uint32_t packet = ec.stripe_size_bytes / ec.data_units;
  offset = local / ec.stripe_size_bytes * packet + local % packet;
  length = std::min<uint64_t>(length, packet - local % packet);
  return (local % ec.stripe_size_bytes) / packet;
}

ReadSlice BlobReadMap::Locate(uint64_t at, uint64_t length) const {
  if (at < info.first || at >= info.eof) return {};
  const auto next_block = std::upper_bound(blocks.begin(), blocks.end(), at, [](uint64_t pos, const ReadMapBlock& b) {
    return pos < b.groups.front().start;
  });
  const auto& block = *std::prev(next_block);
  const auto next = std::upper_bound(block.groups.begin(), block.groups.end(), at,
                                     [](uint64_t pos, const ReadGroup& g) { return pos < g.start; });
  const auto group = std::prev(next);
  const uint64_t end = next != block.groups.end()   ? next->start
                       : next_block != blocks.end() ? next_block->groups.front().start
                                                    : info.eof;
  ReadSlice slice;
  slice.slot = slice.Position(info.ec, at - group->start, std::min(length, end - at));
  slice.group_start = group->start;
  slice.group_end = end;
  slice.group_id = group->group_id;
  slice.eligible_slots = group->eligible_slots;
  slice.block = &block;
  const auto group_index = group - block.groups.begin();
  slice.base = group_index * info.Slots();
  if (!block.tails.empty()) {
    auto t = std::lower_bound(block.tails.begin(), block.tails.end(), group_index,
                              [](const ReadTail& tail, size_t index) { return tail.group_index < index; });
    if (t != block.tails.end() && t->group_index == group_index) slice.tail = *t;
  }
  const auto unit = slice.Source(slice.slot);
  slice.target = &unit.target;
  slice.endpoint = &unit.endpoint;
  slice.chunk_id = unit.id;
  return slice;
}
}  // namespace kyte::meta
