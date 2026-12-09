#pragma once

#include <array>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>

#include "metaserver/store.h"

namespace kytestore::benchmarks::metaserver {
// One MS may acknowledge several independent fresh creates after the same durable commit. Each waiter
// retains its own deadline, arguments and replay result. The first caller starts immediately.
class FdbCreateBatch {
 public:
  using Clock = std::chrono::steady_clock;
  struct Request {
    const kyte::meta::BlobCreateRows& rows;      // Four catalog claims owned by the waiting service call.
    Clock::time_point deadline;                  // Absolute caller deadline, including local queue time.
    std::optional<kyte::meta::Status> result{};  // nullopt asks the service to resolve a known collision.
    bool done = false;                           // Set under the queue mutex after the outcome is known.
  };
  using Submit = std::function<void(std::span<Request*>)>;
  std::optional<kyte::meta::Status> Create(const kyte::meta::Call&, const kyte::meta::BlobCreateRows&, const Submit&);

 private:
  static constexpr size_t kMaxBatch = 32;
  std::mutex mutex_;              // Protects waiting pointers, leadership and completion notification.
  std::condition_variable wake_;  // Followers wake on a completed batch or a change of leader.
  std::deque<Request*> waiting_;  // FIFO of live caller-owned requests not yet admitted to a transaction.
  bool active_ = false;           // One leader may submit a native transaction at a time.
};
}  // namespace kytestore::benchmarks::metaserver
