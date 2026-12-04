#pragma once

#include <array>
#include <atomic>

#include "kytestore/splitmix64.h"

namespace kytestore::blob {
// Only multi-packet EC ranges enter this SDK-local table. A hash collision conservatively shares a scheduling
// hint with another group. It cannot change a data address, a deadline or the set of permitted sources.
class BlobReadActivity {
 public:
  class Scan {
   public:
    Scan(BlobReadActivity& activity, uint64_t group, bool ec) {
      if (!ec) return;
      active_ = &activity.counts_[SplitMix64::Mix(group) % activity.counts_.size()];
      active_->fetch_add(1, std::memory_order_relaxed);
    }
    Scan(const Scan&) = delete;
    Scan& operator=(const Scan&) = delete;
    ~Scan() {
      if (active_) active_->fetch_sub(1, std::memory_order_relaxed);
    }
    size_t Count() const { return active_ ? active_->load(std::memory_order_relaxed) : 1; }

   private:
    std::atomic<uint32_t>* active_ = nullptr;
  };

 private:
  std::array<std::atomic<uint32_t>, 256> counts_{};
};

}  // namespace kytestore::blob
