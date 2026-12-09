#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string_view>
#include <vector>

namespace kytestore::benchmarks::metaserver {
// An immutable rejection filter for namespace names and unscoped operation receipts at one FDB read version.
// A hash collision only sends a request to the ordinary transactional checks.
class FdbCreateSnapshot {
 public:
  using Clock = std::chrono::steady_clock;
  static constexpr size_t kMaxKeys = 131072;
  static constexpr size_t kMaxScanBytes = 24 * 1024 * 1024;
  explicit FdbCreateSnapshot(Clock::time_point started) : refresh_at_(started + std::chrono::seconds(3)) {}

  bool Add(std::string_view catalog_key, size_t physical_bytes) {
    if (version_ || overflow_) return false;
    if (hashes_.size() == kMaxKeys || physical_bytes > kMaxScanBytes - bytes_) {
      overflow_ = true;
      return false;
    }
    bytes_ += physical_bytes;
    hashes_.push_back(std::hash<std::string_view>{}(catalog_key));
    return true;
  }
  // Called only after both snapshot ranges were completely consumed, including all continuation pages.
  void Finish(int64_t version) {
    if (!version_ && !overflow_ && version > 0) {
      std::sort(hashes_.begin(), hashes_.end());
      version_ = version;
    }
  }
  bool Current(Clock::time_point now) const { return now < refresh_at_; }
  int64_t AbsentAt(std::string_view name, std::string_view operation) const {
    const auto seen = [&](std::string_view key) {
      return std::binary_search(hashes_.begin(), hashes_.end(), std::hash<std::string_view>{}(key));
    };
    return version_ > 0 && !seen(name) && !seen(operation) ? version_ : 0;
  }

 private:
  Clock::time_point refresh_at_;  // Monotonic refresh deadline, also bounds retries for a saturated catalog.
  std::vector<size_t> hashes_;    // Hashes of encoded keys, sorted before publication and scoped to this adapter.
  size_t bytes_ = 0;              // Physical key and value bytes scanned while building this filter.
  int64_t version_ = 0;           // Exact native read version. Zero never certifies absence.
  bool overflow_ = false;         // A partial scan must never certify either key.
};
}  // namespace kytestore::benchmarks::metaserver
