#include "sdk_io_slots.h"

namespace kytestore::client {
IoSlot::IoSlot(kytestore_io_pool* pool, uint64_t us) : pool_(pool), acquired_(!pool) {
  if (!pool || !us) return;
  acquired_ = pool->slots.wait(1, us) == 0;
  if (acquired_) {
    const auto count = pool->active.fetch_add(1) + 1;
    auto peak = pool->peak.load(std::memory_order_relaxed);
    while (count > peak && !pool->peak.compare_exchange_weak(peak, count)) {
    }
  }
}
IoSlot::~IoSlot() {
  if (pool_ && acquired_) {
    pool_->active.fetch_sub(1);
    pool_->slots.signal(1);
  }
}
}  // namespace kytestore::client
