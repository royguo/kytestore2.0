#pragma once
#include <cstddef>
#include <cstdint>
#include <utility>

namespace kytestore::memory {
enum class MemoryKind { Heap, Stack, External };
struct BudgetSnapshot {
  std::uint64_t limit = 0, used = 0, peak = 0, rejected = 0;
  std::uint64_t heap = 0, stacks = 0, external = 0;
};
// A process-wide live-allocation budget. Configure only at startup/quiescence;
// zero disables the limit, not accounting. It is not an RSS/cgroup limit.
bool SetBudgetLimit(std::uint64_t bytes) noexcept;
BudgetSnapshot GetBudgetSnapshot() noexcept;
bool TryCharge(std::size_t bytes, MemoryKind kind) noexcept;
void ReleaseCharge(std::size_t bytes, MemoryKind kind) noexcept;
class Reservation {
 public:
  Reservation() = default;
  ~Reservation() { Reset(); }
  Reservation(const Reservation&) = delete;
  Reservation& operator=(const Reservation&) = delete;
  Reservation(Reservation&& other) noexcept { *this = std::move(other); }
  Reservation& operator=(Reservation&& other) noexcept {
    if (this != &other) {
      Reset();
      bytes_ = std::exchange(other.bytes_, 0);
      kind_ = other.kind_;
    }
    return *this;
  }
  bool Acquire(std::size_t bytes, MemoryKind kind = MemoryKind::External) noexcept {
    if (bytes_ || !TryCharge(bytes, kind)) return false;
    bytes_ = bytes;
    kind_ = kind;
    return true;
  }
  void Reset() noexcept {
    if (bytes_) ReleaseCharge(std::exchange(bytes_, 0), kind_);
  }

 private:
  std::size_t bytes_ = 0;
  MemoryKind kind_ = MemoryKind::External;
};
}  // namespace kytestore::memory
