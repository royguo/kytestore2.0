#pragma once

#include <span>

#include "kyte/meta/types.h"
#include "kyte/root/membership.h"

namespace kyte::meta {
// An immutable index over a validated directory with one row per disk ID.
// Selection has no clock, I/O or shared RNG.
class PlacementPolicy {
 public:
  explicit PlacementPolicy(std::vector<root::LiveDisk> disks);
  static uint64_t Seed(BlobId blob, OperationId operation) noexcept;
  Status Select(size_t width, uint64_t seed, std::vector<root::LiveDisk>& out,
                std::span<const kytestore::ChunkServerTarget> avoid = {},
                std::span<const kytestore::ChunkServerTarget> failed = {}) const;
  const root::LiveDisk* Spare(std::span<const std::string_view> occupied_nodes, uint64_t seed) const;
  size_t DiskCount() const noexcept { return disks_.size(); }
  size_t NodeCount() const noexcept { return node_ends_.size(); }

 private:
  void PreferAvailable(std::vector<root::LiveDisk>&, std::span<const kytestore::ChunkServerTarget>,
                       uint64_t seed) const;
  std::vector<root::LiveDisk> disks_;
  // Each half-open interval between successive ends belongs to one node.
  std::vector<size_t> node_ends_;
};
}  // namespace kyte::meta
