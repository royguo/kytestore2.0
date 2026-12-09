#pragma once

#include <condition_variable>
#include <memory>
#include <mutex>

#include "metaserver/placement.h"

namespace kyte::meta {
// Owns RS pagination, lease expiry and single-flight publication. Readers share
// the last complete immutable index while a refresh is in flight.
class PlacementDirectory {
 public:
  PlacementDirectory(root::Membership& roots, uint64_t refresh_us) : roots_(roots), refresh_us_(refresh_us) {}
  // Return a live snapshot with enough distinct nodes. A miss never waits for or starts RS discovery.
  std::shared_ptr<const PlacementPolicy> Cached(size_t required_nodes);
  Status Get(const Call&, size_t required_nodes, std::shared_ptr<const PlacementPolicy>& out);
  Status Refresh(const Call& call) {
    std::shared_ptr<const PlacementPolicy> ignored;
    return Get(call, 0, ignored);
  }

 private:
  Status Fetch(uint64_t deadline, std::shared_ptr<const PlacementPolicy>& out, uint64_t& valid_until);
  root::Membership& roots_;
  const uint64_t refresh_us_;
  std::mutex mutex_;
  std::condition_variable ready_;
  std::shared_ptr<const PlacementPolicy> view_;
  bool fetching_ = false;
  uint64_t valid_until_ = 0, refresh_at_ = 0, retry_at_ = 0;
  Status last_error_;
};
}  // namespace kyte::meta
