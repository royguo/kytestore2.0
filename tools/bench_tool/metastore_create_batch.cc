#include "metastore_create_batch.h"

#include <algorithm>

namespace kytestore::benchmarks::metaserver {
using namespace kyte::meta;
std::optional<Status> FdbCreateBatch::Create(const Call& call, const BlobCreateRows& rows, const Submit& submit) {
  Request request{rows, Clock::now() + std::chrono::microseconds(call.timeout_us)};
  std::unique_lock lock(mutex_);
  waiting_.push_back(&request);
  while (!request.done) {
    if (!active_ && waiting_.front() == &request) {
      std::array<Request*, kMaxBatch> picked{};
      const auto count = std::min(waiting_.size(), picked.size());
      for (size_t i = 0; i < count; ++i) {
        picked[i] = waiting_.front();
        waiting_.pop_front();
      }
      active_ = true;
      lock.unlock();
      auto batch = std::span(picked).first(count);
      try {
        submit(batch);
      } catch (...) {
        // An exception during submission cannot certify rollback. Resolve each original operation ID on replay.
        for (auto* item : batch) item->result = Status{KYTESTORE_OUTCOME_UNKNOWN, {}};
      }
      lock.lock();
      for (auto* item : batch) item->done = true;
      active_ = false;
      wake_.notify_all();
    } else if (wake_.wait_until(lock, request.deadline) == std::cv_status::timeout && !request.done) {
      auto pos = std::find(waiting_.begin(), waiting_.end(), &request);
      if (pos != waiting_.end()) {
        waiting_.erase(pos);
        wake_.notify_all();
        return Status{KYTESTORE_DEADLINE_EXCEEDED, "create queue deadline"};
      }
      // Already submitted. Keep caller-owned arguments alive until the native deadline or commit resolves.
      wake_.wait(lock, [&] { return request.done; });
    }
  }
  return std::move(request.result);
}
}  // namespace kytestore::benchmarks::metaserver
