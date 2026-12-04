#include "kytestore/memory_budget.h"

#include <atomic>
#include <cstdlib>
#include <limits>

namespace kytestore::memory {
// Global operator new uses these counters before dynamic initialization.
struct ProcessBudgetCounters {
  std::atomic<uint64_t> limit{0};      // Process memory limit in bytes.
  std::atomic<uint64_t> used{0};       // Bytes currently reserved.
  std::atomic<uint64_t> peak{0};       // Peak bytes reserved.
  std::atomic<uint64_t> rejected{0};   // Reservations refused.
  std::atomic<uint64_t> by_kind[3]{};  // Bytes indexed by reservation kind.
};
static constinit ProcessBudgetCounters budget;

bool SetBudgetLimit(uint64_t bytes) noexcept {
  if (bytes && bytes < budget.used.load(std::memory_order_relaxed)) return false;
  budget.limit.store(bytes, std::memory_order_relaxed);
  return true;
}
bool TryCharge(size_t bytes, MemoryKind kind) noexcept {
  auto current = budget.used.load(std::memory_order_relaxed);
  const auto ceiling = budget.limit.load(std::memory_order_relaxed);
  for (;;) {
    if (bytes > std::numeric_limits<uint64_t>::max() - current ||
        (ceiling && (current > ceiling || bytes > ceiling - current))) {
      budget.rejected.fetch_add(1, std::memory_order_relaxed);
      return false;
    }
    if (budget.used.compare_exchange_weak(current, current + bytes, std::memory_order_relaxed)) break;
  }
  budget.by_kind[static_cast<unsigned>(kind)].fetch_add(bytes, std::memory_order_relaxed);
  const auto value = current + bytes;
  auto high = budget.peak.load(std::memory_order_relaxed);
  while (value > high && !budget.peak.compare_exchange_weak(high, value, std::memory_order_relaxed)) {
  }
  return true;
}
void ReleaseCharge(size_t bytes, MemoryKind kind) noexcept {
  if (budget.by_kind[static_cast<unsigned>(kind)].fetch_sub(bytes, std::memory_order_relaxed) < bytes ||
      budget.used.fetch_sub(bytes, std::memory_order_relaxed) < bytes)
    std::abort();
}
BudgetSnapshot GetBudgetSnapshot() noexcept {
  // Approximate cross-counter snapshot during concurrent allocations; the total
  // admission CAS is exact and never exceeds its configured ceiling.
  return {budget.limit.load(),      budget.used.load(),       budget.peak.load(),      budget.rejected.load(),
          budget.by_kind[0].load(), budget.by_kind[1].load(), budget.by_kind[2].load()};
}
}  // namespace kytestore::memory
