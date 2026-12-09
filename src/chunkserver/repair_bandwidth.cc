#include "chunkserver/repair_bandwidth.h"

#include <cmath>

#include "common/request_context.h"

namespace kyte::v2::local {
RepairBandwidth::Waiter::Waiter(RepairBandwidth& owner) : budget(owner), prev(owner.tail_) {
  if (prev)
    prev->next = this;
  else
    budget.head_ = this;
  budget.tail_ = this;
}
RepairBandwidth::Waiter::~Waiter() {
  if (prev)
    prev->next = next;
  else
    budget.head_ = next;
  if (next)
    next->prev = prev;
  else
    budget.tail_ = prev;
}
void RepairBandwidth::Refill(uint64_t now) noexcept {
  if (last_us_ && rate_) {
    const double per_us = double(uint64_t(rate_) << 20) / 1000000.0;
    credit_ = std::min<double>(kQuantum, credit_ + (now - last_us_) * per_us);
  }
  last_us_ = now;
}
void RepairBandwidth::Configure(uint32_t rate) noexcept {
  if (rate == rate_) return;
  Refill(kytestore::SystemUtil::MonotonicMicros());
  rate_ = rate;
}
bool RepairBandwidth::TryAcquire(RepairTraffic kind, size_t bytes) { return !head_ && Debit(kind, bytes); }
bool RepairBandwidth::Debit(RepairTraffic kind, size_t bytes) {
  if (stopping_ || !rate_) return false;
  Refill(kytestore::SystemUtil::MonotonicMicros());
  if (double(bytes) > credit_) return false;
  credit_ -= double(bytes);
  stats_.bytes[size_t(kind)] += bytes;
  return true;
}
Result RepairBandwidth::Acquire(RepairTraffic kind, size_t bytes, IoDeadline deadline) {
  kytestore::tracing::StageTimer budget(kytestore::tracing::Stage::RepairBudget);
  while (bytes) {
    if (stopping_) return {Code::kUnavailable, "repair IO is stopping"};
    if (!rate_) return {Code::kInvalidArgument, "repair bandwidth must be positive"};
    if (deadline.Expired()) return IoDeadline::Rejected();
    const size_t part = std::min(bytes, kQuantum);
    if (!TryAcquire(kind, part)) {
      // Stack-owned FIFO requests cannot be overtaken by a scrub or by small donor reads.
      Waiter waiting(*this);
      while (head_ != &waiting || !Debit(kind, part)) {
        if (stopping_) return {Code::kUnavailable, "repair IO is stopping"};
        if (deadline.Expired()) return IoDeadline::Rejected();
        if (!rate_) return {Code::kInvalidArgument, "repair bandwidth must be positive"};
        const uint64_t delay =
            head_ == &waiting
                ? uint64_t(std::ceil((double(part) - credit_) * 1000000.0 / double(uint64_t(rate_) << 20)))
                : 1000;
        const auto wait = std::min({std::max<uint64_t>(1, delay), uint64_t{10000}, deadline.Remaining()});
        const auto start = kytestore::SystemUtil::MonotonicMicros();
        if (sleep_)
          sleep_(wait);
        else if (yield_)
          yield_();
        else
          return {Code::kBusy, "repair budget exhausted without an owner scheduler"};
        stats_.wait_us += kytestore::SystemUtil::MonotonicMicros() - start;
        if (deadline.Expired()) return IoDeadline::Rejected();
      }
    }
    bytes -= part;
  }
  return {};
}
}  // namespace kyte::v2::local
