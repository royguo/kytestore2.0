#pragma once
#include <map>

#include "kytestore/cache/cache.h"
#include "kytestore/cpp/resource_topology.h"

namespace kytestore::cache {
// RS stores only exceptions to the immutable modulo assignment. Unassigned IDs retain their original role.
// The plugin alone chooses a temporary owner when a logical shard has no writer.
class Plan {
 public:
  static Status Move(const Options&, const ResourceTopology&, uint64_t expected, std::string_view request_id,
                     const std::vector<BucketMove>&, uint64_t& committed);
  Status Load(const Options&, const ResourceTopology&);
  uint64_t Revision() const { return revision_; }
  // Build the fallback table from a single election snapshot. A zero ID means a vacant shard.
  void Place(const std::vector<uint64_t>& writers);
  uint16_t Route(uint32_t bucket, uint16_t shards) const;
  std::vector<uint32_t> Select(const Options&, uint16_t shard) const;

 private:
  uint64_t revision_ = 0;                   // Committed override map revision, zero before the first change.
  std::map<uint32_t, uint16_t> overrides_;  // Sparse logical bucket to assigned shard, excluding temporary fallback.
  std::vector<uint16_t> active_;            // Shards with an eligible writer, sorted by shard ID.
  std::vector<uint16_t> vacant_;            // Rank among vacant shards by shard ID. UINT16_MAX denotes an active shard.
};
}  // namespace kytestore::cache
