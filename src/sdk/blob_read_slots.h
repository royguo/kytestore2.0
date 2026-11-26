#pragma once

#include <array>
#include <atomic>
#include <mutex>

#include "blob_condition.h"
#include "blob_deadline.h"
#include "kytestore/memory/instance_budget.h"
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

// A donor can outlive its coordinator. All direct reads, retries and donors of one parallel PRead share this window.
// Only a task about to issue an actual RPC takes a slot; a worker waiting for decoding inputs never holds one.
class BlobReadSlots {
 public:
  BlobReadSlots(size_t limit, memory::InstanceBudget::Lease charge)
      : limit_(limit), free_(limit), charge_(std::move(charge)) {}
  size_t Limit() const { return limit_; }
  class Permit {
   public:
    explicit Permit(BlobReadSlots* slots) : slots_(slots) {
      if (!slots_) return;
      std::unique_lock lock(slots_->mutex_);
      if (!slots_->free_) {
        ++slots_->waiters_;
        const auto remaining = BlobDeadline::Current().Remaining();
        auto available = [&] { return slots_->free_ != 0; };
        if (remaining == UINT64_MAX)
          slots_->ready_.wait(lock, available);
        else
          expired_ = !slots_->ready_.wait_for(lock, std::chrono::microseconds(remaining), available);
        --slots_->waiters_;
        if (expired_) return;
      }
      --slots_->free_;
    }
    ~Permit() {
      if (slots_ && !expired_) {
        std::lock_guard lock(slots_->mutex_);
        ++slots_->free_;
        if (slots_->waiters_) slots_->ready_.notify_one();
      }
    }
    Permit(const Permit&) = delete;
    Permit& operator=(const Permit&) = delete;
    bool Expired() const { return expired_; }

   private:
    BlobReadSlots* slots_;
    bool expired_ = false;
  };

 private:
  std::mutex mutex_;
  BlobCondition ready_;
  const size_t limit_;
  size_t free_;
  size_t waiters_ = 0;
  memory::InstanceBudget::Lease charge_;
};
}  // namespace kytestore::blob
