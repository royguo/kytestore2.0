#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

#include "kyte/io_deadline.h"
#include "kyte/meta/store.h"
#include "kyte/protocol/openmetrics_counters.h"

namespace kyte::meta {
// One worker per MS refills independent namespace-local ranges on demand. Zero is never an issued ID.
class IdAllocator {
 public:
  IdAllocator(MetadataStore&, uint64_t namespace_id, uint64_t batch, uint64_t low_watermark);
  ~IdAllocator();
  uint64_t TryNext(IdKind, uint64_t count = 1);
  Status WaitNext(IdKind, uint64_t count, const v2::local::IoDeadline&, uint64_t& first);
  // Some mutations discover their ID demand inside the catalog transaction. A cold cache reserves
  // the exact span on that connection, so a saturated pool can still make progress.
  uint64_t TakeInTransaction(Transaction&, IdKind, uint64_t count = 1);
  void Stop();
  void Metrics(protocol::OpenMetricsCounters&) const;

 private:
  using Clock = std::chrono::steady_clock;
  struct Stream {
    IdRange current;                        // Owned IDs consumed first by this MS.
    IdRange spare;                          // Second committed interval, possibly nonadjacent.
    Status terminal;                        // Permanent refill failure after usable IDs run out.
    uint64_t requested = 0;                 // Minimum refill size, or zero when idle.
    Clock::time_point retry_at{};           // Earliest next attempt after a storage failure.
    std::chrono::milliseconds backoff{20};  // Current retry delay for this kind.
    uint64_t refills = 0;                   // Confirmed background reservations.
    uint64_t failures = 0;                  // Failed or uncertain background reservations.
    uint64_t waits = 0;                     // Requests that waited for a committed span.
    uint64_t inline_requests = 0;           // Cold allocation attempts inside a catalog transaction.
  };
  uint64_t TakeLocked(Stream&, uint64_t count);
  void Run();
  MetadataStore& store_;
  const uint64_t namespace_id_, batch_, low_watermark_;
  mutable std::mutex mutex_;
  std::condition_variable demand_, available_;
  std::array<Stream, kIdNames.size()> streams_{};
  bool stopping_ = false;
  std::thread worker_;
};
}  // namespace kyte::meta
