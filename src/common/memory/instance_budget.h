#pragma once

#include <atomic>
#include <cstdint>
#include <new>
#include <utility>

namespace kytestore::memory {
// Reservations belong to one library instance. The owner outlives every lease,
// including late replies which keep a shared reference to the runtime.
class InstanceBudget {
 public:
  explicit InstanceBudget(uint64_t limit) : limit_(limit) {}
  class Lease {
   public:
    Lease() = default;
    explicit Lease(InstanceBudget& owner) : owner_(&owner) {}
    Lease(Lease&& other) noexcept { *this = std::move(other); }
    Lease& operator=(Lease&& other) noexcept {
      if (this != &other) {
        Reset();
        owner_ = other.owner_;
        bytes_ = std::exchange(other.bytes_, 0);
      }
      return *this;
    }
    ~Lease() { Reset(); }
    Lease(const Lease&) = delete;
    Lease& operator=(const Lease&) = delete;
    uint64_t Size() const noexcept { return bytes_; }
    Lease Sibling() const noexcept { return owner_ ? Lease(*owner_) : Lease(); }
    bool TryGrow(uint64_t bytes) noexcept {
      if (!owner_ || !bytes) return true;
      auto used = owner_->used_.load(std::memory_order_relaxed);
      do {
        if (bytes > owner_->limit_ - used) {
          owner_->rejected_.fetch_add(1, std::memory_order_relaxed);
          return false;
        }
      } while (!owner_->used_.compare_exchange_weak(used, used + bytes, std::memory_order_relaxed));
      bytes_ += bytes;
      return true;
    }
    void Grow(uint64_t bytes) {
      if (!TryGrow(bytes)) throw std::bad_alloc();
    }
    void Reset() noexcept {
      if (bytes_) owner_->used_.fetch_sub(std::exchange(bytes_, 0), std::memory_order_relaxed);
    }

   private:
    InstanceBudget* owner_ = nullptr;
    uint64_t bytes_ = 0;
  };
  uint64_t Used() const noexcept { return used_.load(std::memory_order_relaxed); }
  uint64_t Limit() const noexcept { return limit_; }
  uint64_t Rejections() const noexcept { return rejected_.load(std::memory_order_relaxed); }

 private:
  const uint64_t limit_;
  std::atomic<uint64_t> used_{}, rejected_{};
};
}  // namespace kytestore::memory
