#pragma once
#include <map>

#include "kytestore/cache/cache.h"
#include "kytestore/cpp/resource_topology.h"

namespace kytestore::cache {
// RS stores only exceptions to the immutable modulo assignment. Unassigned IDs retain their original role.
// A vacant role temporarily uses the same balanced fallback as the Blob peer directory.
class Plan {
 public:
  static Status Move(const Options&, const ResourceTopology&, uint64_t expected, std::string_view request_id,
                     const std::vector<BucketMove>&, uint64_t& committed);
  Status Load(const Options&, const ResourceTopology&);
  uint64_t Revision() const { return revision_; }
  uint64_t Route(uint32_t bucket, uint16_t shards) const;
  std::vector<uint32_t> Select(const Options&, const TopologySnapshot&, uint64_t sdk_id) const;

 private:
  uint64_t revision_ = 0;                   // Committed override map revision, zero before the first change.
  std::map<uint32_t, uint16_t> overrides_;  // Sparse logical bucket to assigned shard, excluding temporary fallback.
};
}  // namespace kytestore::cache
