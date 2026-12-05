#pragma once
#include "chunkserver/chunk_types.h"
#include "common/io_deadline.h"
#include "service/chunkserver_options.h"

namespace kyte::v2::local {
// One bucket per storage owner/process. Idle time earns at most one IO quantum.
class RepairBandwidth {
 public:
  static constexpr size_t kQuantum = 256U << 10;
  void Configure(uint32_t mib_per_second) noexcept;
  bool TryAcquire(RepairTraffic kind, size_t bytes);
  Result Acquire(RepairTraffic kind, size_t bytes, IoDeadline deadline);
  const auto& Stats() const noexcept { return stats_; }
  void SetWait(void (*sleep)(uint64_t), void (*yield)()) {
    sleep_ = sleep;
    yield_ = yield;
  }
  void Stop() { stopping_ = true; }
  bool Stopping() const noexcept { return stopping_; }

 private:
  struct Waiter {
    RepairBandwidth& budget;  // Owning process-wide repair bandwidth limiter.
    Waiter* prev;             // Previous waiter in admission order.
    Waiter* next = nullptr;   // Next waiter in admission order.
    explicit Waiter(RepairBandwidth& owner);
    ~Waiter();
  };
  Waiter *head_ = nullptr, *tail_ = nullptr;
  bool Debit(RepairTraffic kind, size_t bytes);
  void Refill(uint64_t now) noexcept;
  uint32_t rate_ = ChunkRepairOptions{}.io_mib_per_second;
  uint64_t last_us_ = 0;
  double credit_ = kQuantum;
  void (*sleep_)(uint64_t) = nullptr;
  void (*yield_)() = nullptr;
  bool stopping_ = false;
  RepairTrafficStats stats_;
};
}  // namespace kyte::v2::local
