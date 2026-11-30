#include <chrono>
#include <map>

#include "kyte/meta/blob_validation.h"
#include "kyte/meta/replica_health.h"
#include "kyte/meta/service.h"

namespace kyte::meta {
class ReadMapBuilder {
 public:
  explicit ReadMapBuilder(BlobReadMap& out) : out_(out) {}

  Status Append(const GroupRecord& group, uint64_t id, uint64_t length, GroupState state, uint64_t limit) {
    const auto& p = group.chunk.plan;
    auto& info = out_.info;
    if (group.state != state || group.blob.high != info.blob.high || group.blob.low != info.blob.low ||
        p.key.chunk_id != id || p.blob_start != info.eof || info.eof > limit || length > limit - info.eof ||
        length > p.capacity_bytes || p.replica_type != info.replica_type || p.replica_count != info.replica_count ||
        !BlobValidation::SameLayout(p.ec, info.ec) || !BlobValidation::ValidatePlan(p).ok())
      return {KYTESTORE_CORRUPTION, "inconsistent group in Blob read map"};
    if (!length) return state == GroupState::Active ? Status{} : Status{KYTESTORE_CORRUPTION, "empty sealed mapping"};
    if (out_.blocks.empty() || out_.blocks.back().groups.size() == ReadMapBlock::kMaxGroups) {
      out_.blocks.emplace_back();
      disks_.clear();
    }
    auto& block = out_.blocks.back();
    if ((p.replica_type == ReplicaType::EcUaw) != group.chunk.uaw.has_value())
      return {KYTESTORE_CORRUPTION, "protection policy differs from published progress"};
    if (group.chunk.uaw) {
      const auto& proof = *group.chunk.uaw;
      if (proof.units.size() != p.replicas.size() || proof.protected_length < length ||
          proof.parity_prefix > proof.protected_length || proof.parity_prefix % p.ec.stripe_size_bytes ||
          proof.protected_length - proof.parity_prefix >= p.ec.stripe_size_bytes)
        return {KYTESTORE_CORRUPTION, "inconsistent protected tail in read map"};
      if (proof.parity_prefix < proof.protected_length)
        block.tails.push_back(ReadTail::From(uint16_t(block.groups.size()), p, proof));
    }
    block.groups.push_back({p.blob_start, id, ReplicaHealthPolicy::ReadableSlots(group)});
    for (const auto& slot : p.replicas) {
      if (!slot.unique_id && (block.groups.back().eligible_slots & (UINT64_C(1) << slot.slot)))
        return {KYTESTORE_CORRUPTION, "published read route has no bound instance"};
      auto [it, inserted] = disks_.try_emplace(slot.target.disk_id, static_cast<uint16_t>(block.targets.size()));
      if (inserted)
        block.targets.push_back({slot.target, slot.endpoint});
      else if (block.targets[it->second].target != slot.target)
        return {KYTESTORE_CORRUPTION, "read map binds a disk to different nodes"};
      block.chunk_ids.push_back(slot.unit_chunk_id);
      block.unique_ids.push_back(slot.unique_id);
      block.target_indices.push_back(it->second);
    }
    info.eof += length;
    return {};
  }

 private:
  BlobReadMap& out_;
  std::map<std::string, uint16_t, std::less<>> disks_;
};

Status Service::OpenRead(const Call& c, BlobId id, BlobReadMap& out) {
  bool unchanged = false;
  return ReadMapIfChanged(c, {id}, out, unchanged);
}
Status Service::ReadMapIfChanged(const Call& c, const ReadMapStamp& cached, BlobReadMap& out, bool& unchanged) {
  const auto id = cached.blob;
  unchanged = false;
  BlobReadMap snapshot;
  const auto started = std::chrono::steady_clock::now();
  auto status = Transact(c, Access::ReadMap, [&](Transaction& tx) -> Status {
    BlobRecord blob;
    auto s = Load(tx, id, blob);
    if (!s.ok()) return s;
    const auto& b = blob.state;
    snapshot.info = {id,   b.capacity_bytes, b.first_valid_offset, b.first_valid_offset, b.map_version, b.replica_type,
                     b.ec, b.replica_count};
    if (!snapshot.Valid(id) || b.sealed_prefix_end < b.first_valid_offset || b.sealed_prefix_end > b.CapacityEnd())
      return {KYTESTORE_CORRUPTION, "invalid Blob read boundaries"};
    // An active tail can grow without a new routing revision. Test its confirmed length in the same
    // repeatable-read snapshot used below so growth, Close or truncation can return the new map in this RPC.
    if (cached.map_version == b.map_version && cached.first == b.first_valid_offset &&
        cached.eof >= b.sealed_prefix_end && cached.eof <= b.CapacityEnd()) {
      const auto tail = blob.active ? tx.Required<GroupRecord>({Table::Group, blob.active}).confirmed : 0;
      if (cached.eof - b.sealed_prefix_end == tail) {
        unchanged = true;
        return {};
      }
    }
    ReadMapBuilder builder(snapshot);
    while (snapshot.info.eof < b.sealed_prefix_end) {
      if (uint64_t(std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - started)
                       .count()) >= c.timeout_us)
        return {KYTESTORE_DEADLINE_EXCEEDED, "reading Blob mapping"};
      auto rows = tx.Range({Table::Mapping, id.low, snapshot.info.eof},
                           {Table::Mapping, id.low, b.sealed_prefix_end - 1}, ReadMapBlock::kMaxGroups);
      if (rows.empty()) return {KYTESTORE_CORRUPTION, "missing sealed mapping"};
      std::vector<uint64_t> ids;
      ids.reserve(rows.size());
      for (const auto& row : rows) ids.push_back(std::get<uint64_t>(row.second));
      const auto groups = tx.ReadGroups(ids);
      if (groups.size() != rows.size()) return {KYTESTORE_CORRUPTION, "missing mapped groups"};
      for (size_t i = 0; i < rows.size(); ++i) {
        if (rows[i].first.index != snapshot.info.eof) return {KYTESTORE_CORRUPTION, "gap in sealed mapping"};
        s = builder.Append(groups[i], ids[i], groups[i].chunk.mapped_length, GroupState::Sealed, b.sealed_prefix_end);
        if (!s.ok()) return s;
      }
    }
    if (blob.active) {
      const auto& tail = tx.Required<GroupRecord>({Table::Group, blob.active});
      return builder.Append(tail, blob.active, tail.confirmed, GroupState::Active, b.CapacityEnd());
    }
    return {};
  });
  if (status.ok() && !unchanged) out = std::move(snapshot);
  return status;
}
}  // namespace kyte::meta
