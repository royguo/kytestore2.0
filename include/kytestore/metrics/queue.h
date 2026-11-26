#pragma once
#include <algorithm>
#include <cassert>

#include "kytestore/system_util.h"

namespace kytestore::metrics {
struct QueueSnapshot {
  uint64_t depth = 0;       // Current number of queued entries.
  uint64_t peak = 0;        // Maximum observed queue depth.
  uint64_t bytes = 0;       // Bytes currently queued.
  uint64_t peak_bytes = 0;  // Peak queued bytes.
  uint64_t entered = 0;     // Number of entries that entered the queue.
  uint64_t oldest_us = 0;   // Age of the oldest queued entry in microseconds.
};
// Owner-confined intrusive accounting; no allocation or polling of waiters.
// Ticket lifetime must be shorter than the tracker. Snapshot is owner-only.
class QueueTracker {
 public:
  class Ticket {
   public:
    Ticket() = default;
    Ticket(const Ticket&) = delete;
    Ticket& operator=(const Ticket&) = delete;
    ~Ticket() { Reset(); }
    void Enter(QueueTracker& queue, uint64_t bytes = 0) noexcept {
      assert(!owner_);
      owner_ = &queue;
      bytes_ = bytes;
      started_ = SystemUtil::MonotonicMicros();
      previous_ = queue.tail_;
      if (previous_)
        previous_->next_ = this;
      else
        queue.head_ = this;
      queue.tail_ = this;
      auto& s = queue.stats_;
      ++s.depth;
      ++s.entered;
      s.bytes += bytes;
      s.peak = std::max(s.peak, s.depth);
      s.peak_bytes = std::max(s.peak_bytes, s.bytes);
    }
    void Reset() noexcept {
      if (!owner_) return;
      if (previous_)
        previous_->next_ = next_;
      else
        owner_->head_ = next_;
      if (next_)
        next_->previous_ = previous_;
      else
        owner_->tail_ = previous_;
      --owner_->stats_.depth;
      owner_->stats_.bytes -= bytes_;
      owner_ = nullptr;
      previous_ = next_ = nullptr;
    }
    uint64_t bytes() const noexcept { return bytes_; }
    bool active() const noexcept { return owner_ != nullptr; }

   private:
    friend class QueueTracker;
    QueueTracker* owner_ = nullptr;
    Ticket* previous_ = nullptr;
    Ticket* next_ = nullptr;
    uint64_t started_ = 0, bytes_ = 0;
  };
  QueueTracker() = default;
  QueueTracker(const QueueTracker&) = delete;
  QueueTracker& operator=(const QueueTracker&) = delete;
  ~QueueTracker() { assert(!head_); }
  QueueSnapshot Snapshot() const noexcept {
    auto result = stats_;
    if (head_) result.oldest_us = SystemUtil::MonotonicMicros() - head_->started_;
    return result;
  }

 private:
  QueueSnapshot stats_;
  Ticket* head_ = nullptr;
  Ticket* tail_ = nullptr;
};
}  // namespace kytestore::metrics
