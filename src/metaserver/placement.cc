#include "kyte/meta/placement.h"

#include <algorithm>
#include <tuple>

#include "kytestore/splitmix64.h"

namespace kyte::meta {
PlacementPolicy::PlacementPolicy(std::vector<root::LiveDisk> disks) : disks_(std::move(disks)) {
  std::erase_if(disks_, [](const auto& d) { return !d.accepts_new_groups || !d.session || !d.remaining_lease_us; });
  std::sort(disks_.begin(), disks_.end(), [](const auto& a, const auto& b) {
    return std::tie(a.node_id, a.disk_id) < std::tie(b.node_id, b.disk_id);
  });
  for (size_t i = 0; i < disks_.size(); ++i) {
    if (i + 1 == disks_.size() || disks_[i].node_id != disks_[i + 1].node_id) node_ends_.push_back(i + 1);
  }
}

uint64_t PlacementPolicy::Seed(BlobId blob, OperationId operation) noexcept {
  using Rng = kytestore::SplitMix64;
  return Rng::Mix(Rng::Mix(Rng::Mix(Rng::Mix(blob.high) ^ blob.low) ^ operation.high) ^ operation.low);
}

Status PlacementPolicy::Select(size_t width, uint64_t seed, std::vector<root::LiveDisk>& out,
                               std::span<const kytestore::ChunkServerTarget> avoid,
                               std::span<const kytestore::ChunkServerTarget> failed) const {
  out.clear();
  if (!width || width > ReadMapInfo::kMaxSlots)
    return {KYTESTORE_INVALID_ARGUMENT, "group width is outside the supported slot range"};
  if (width > NodeCount())
    return {KYTESTORE_UNAVAILABLE, "placement requires " + std::to_string(width) +
                                       " distinct nodes, available nodes=" + std::to_string(NodeCount()) +
                                       ", eligible disks=" + std::to_string(disks_.size())};

  // Draw a rank among the remaining disks. Map it back to the original index by
  // skipping whole previously selected nodes. Scratch space depends only on group width.
  std::array<std::pair<size_t, size_t>, ReadMapInfo::kMaxSlots> excluded;
  auto last = excluded.begin();
  size_t remaining = disks_.size();
  kytestore::SplitMix64 random(seed);
  out.reserve(width);
  for (size_t slot = 0; slot < width; ++slot) {
    size_t index = random.Below(remaining);
    for (auto it = excluded.begin(); it != last && it->first <= index; ++it) index += it->second;
    const auto node = std::upper_bound(node_ends_.begin(), node_ends_.end(), index);
    const size_t begin = node == node_ends_.begin() ? 0 : node[-1];
    const std::pair interval{begin, *node - begin};
    out.push_back(disks_[index]);
    auto pos = std::lower_bound(excluded.begin(), last, interval);
    std::move_backward(pos, last, last + 1);
    *pos = interval;
    ++last;
    remaining -= interval.second;
  }
  if (!avoid.empty()) PreferAvailable(out, avoid, seed);
  if (!failed.empty()) PreferAvailable(out, failed, seed);
  return {};
}
void PlacementPolicy::PreferAvailable(std::vector<root::LiveDisk>& out,
                                      std::span<const kytestore::ChunkServerTarget> avoid, uint64_t seed) const {
  kytestore::SplitMix64 random(seed);
  const size_t width = out.size();
  // This group may have outlived an RS disk lease. Prefer a sibling SSD or a spare
  // node before retrying a target absent from the predecessor's read route.
  auto avoided = [&](const auto& disk) {
    return std::ranges::any_of(avoid,
                               [&](const auto& a) { return a.node_id == disk.node_id && a.disk_id == disk.disk_id; });
  };
  std::vector<std::string_view> occupied;
  occupied.reserve(width + avoid.size());
  for (const auto& d : out) occupied.push_back(d.node_id);
  for (const auto& d : avoid) occupied.push_back(d.node_id);
  for (size_t i = 0; i < out.size(); ++i) {
    if (!avoided(out[i])) continue;
    const auto siblings = std::ranges::equal_range(disks_, out[i].node_id, {}, &root::LiveDisk::node_id);
    const auto sibling = std::ranges::find_if_not(siblings, avoided);
    if (sibling != siblings.end())
      out[i] = *sibling;
    else if (const auto* spare = Spare(occupied, random.Below(UINT64_MAX)))
      out[i] = *spare;
    occupied[i] = out[i].node_id;
  }
}
const root::LiveDisk* PlacementPolicy::Spare(std::span<const std::string_view> occupied, uint64_t seed) const {
  if (disks_.empty()) return nullptr;
  kytestore::SplitMix64 random(seed);
  size_t index = random.Below(disks_.size());
  for (size_t visited = 0; visited < NodeCount(); ++visited) {
    const auto& disk = disks_[index];
    if (std::find(occupied.begin(), occupied.end(), disk.node_id) == occupied.end()) return &disk;
    index = *std::upper_bound(node_ends_.begin(), node_ends_.end(), index);
    if (index == disks_.size()) index = 0;
  }
  return nullptr;
}
}  // namespace kyte::meta
