#pragma once
#include <photon/thread/thread.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/memory/dma_mapping.h"
#include "common/metrics/queue.h"

namespace kytestore::memory {
// One OS owner, cooperative waiters, bounded leases. The provider controls DMA
// registration; ordinary process allocations never enter this pool.
class DmaPool {
 public:
  using AllocateFn = void* (*)(std::size_t);
  using FreeFn = void (*)(void*);
  struct Stats {
    std::size_t allocations = 0;   // New DMA backing allocations.
    std::size_t acquisitions = 0;  // Successful checkout operations.
    std::size_t waits = 0;         // Acquisitions that had to wait.
    std::size_t live = 0;          // Currently live DMA buffers.
    std::size_t peak = 0;          // Peak concurrent buffer occupancy.
    std::size_t acquiring = 0;     // Acquisitions currently in progress.
    std::size_t rejected = 0;      // Acquisitions rejected for lack of capacity.
  };
  DmaPool(std::size_t bytes, std::size_t limit, bool cache, AllocateFn allocate, FreeFn free,
          std::size_t warmup = SIZE_MAX)
      : owner_(std::this_thread::get_id()),
        bytes_(bytes),
        limit_(limit),
        cache_(cache),
        allocate_(allocate),
        free_(free),
        permits_(limit) {
    try {
      if (cache_) {
        free_list_.reserve(limit);
        blocks_.reserve(limit);
        for (std::size_t i = 0; i < std::min(limit, warmup); ++i) {
          auto* p = allocate_(bytes_);
          if (!p) throw std::bad_alloc();
          // Fault in warm pages at startup, on their owner/NUMA node. Growing
          // the pool later remains uninitialized; received/read bytes fill it.
          std::memset(p, 0, bytes_);
          try {
            blocks_.try_emplace(p);
          } catch (...) {
            free_(p);
            throw;
          }
          free_list_.push_back(p);
          ++stats_.allocations;
        }
      }
    } catch (...) {
      for (const auto& [p, block] : blocks_) free_(p);
      throw;
    }
  }
  ~DmaPool() {
    CheckOwner();
    if (stats_.live || stats_.acquiring) std::terminate();
    for (auto& [p, block] : blocks_) {
      block.mapping.reset();
      free_(p);
    }
  }
  DmaPool(const DmaPool&) = delete;
  DmaPool& operator=(const DmaPool&) = delete;
  void* Acquire(photon::Timeout timeout = {}) {
    CheckOwner();
    ++stats_.acquiring;
    struct Guard {
      std::size_t& count;  // Counter decremented when this acquisition guard exits.
      ~Guard() { --count; }
    } guard{stats_.acquiring};
    kytestore::metrics::QueueTracker::Ticket waiting;
    if (WouldWait()) {
      ++stats_.waits;
      waiting.Enter(waiters_, bytes_);
    }
    if (permits_.wait(1, timeout) != 0) return nullptr;
    waiting.Reset();
    void* p = nullptr;
    if (cache_ && !free_list_.empty()) {
      p = free_list_.back();
      free_list_.pop_back();
      blocks_.at(p).busy = true;
    } else {
      p = allocate_(bytes_);
      if (!p) {
        permits_.signal(1);
        errno = ENOMEM;
        return nullptr;
      }
      try {
        blocks_.try_emplace(p).first->second.busy = true;
      } catch (...) {
        free_(p);
        permits_.signal(1);
        throw;
      }
      ++stats_.allocations;
    }
    ++stats_.acquisitions;
    ++stats_.live;
    stats_.peak = std::max(stats_.peak, stats_.live);
    return p;
  }
  // Owner-local and non-yielding, including allocator/publish callbacks. Reserve
  // the complete request before taking any blocks. Caller owns published loans
  // and rolls them back if allocation throws; false means no loans were taken.
  bool TryAcquireMany(std::size_t count, void* context, void (*publish)(void*, std::size_t, void*) noexcept) {
    CheckOwner();
    if (count > permits_.count()) {
      ++stats_.rejected;
      return false;
    }
    for (std::size_t i = 0; i < count; ++i) {
      auto* p = Acquire();
      if (!p) throw std::bad_alloc();
      publish(context, i, p);
    }
    return true;
  }
  void Release(void* p) noexcept {
    CheckOwner();
    auto it = blocks_.find(p);
    if (it == blocks_.end() || !it->second.busy) std::terminate();
    if (cache_) {
      it->second.busy = false;
      free_list_.push_back(p);
    } else {
      blocks_.erase(it);
      free_(p);
    }
    --stats_.live;
    permits_.signal(1);
  }
  bool Owns(void* p, std::size_t bytes) const {
    CheckOwner();
    const auto it = blocks_.find(p);
    return bytes <= bytes_ && it != blocks_.end() && it->second.busy;
  }
  DmaMappingSlot* MappingSlot(void* p) { return cache_ ? &blocks_.at(p).mapping : nullptr; }
  bool WouldWait() const {
    CheckOwner();
    return permits_.count() == 0;
  }
  kytestore::metrics::QueueSnapshot WaitQueue() const {
    CheckOwner();
    return waiters_.Snapshot();
  }
  Stats stats() const {
    CheckOwner();
    return stats_;
  }
  std::size_t capacity() const noexcept { return limit_; }
  std::size_t block_bytes() const noexcept { return bytes_; }
  std::size_t resident_bytes() const {
    CheckOwner();
    return blocks_.size() * bytes_;
  }

 private:
  void CheckOwner() const {
    if (std::this_thread::get_id() != owner_) std::terminate();
  }
  std::thread::id owner_;
  std::size_t bytes_, limit_;
  bool cache_;
  AllocateFn allocate_;
  FreeFn free_;
  photon::semaphore permits_;
  struct Block {
    bool busy = false;       // The block has an outstanding loan.
    DmaMappingSlot mapping;  // Destroy before freeing the backing allocation.
  };
  std::unordered_map<void*, Block> blocks_;
  std::vector<void*> free_list_;
  Stats stats_;
  kytestore::metrics::QueueTracker waiters_;
};
}  // namespace kytestore::memory
