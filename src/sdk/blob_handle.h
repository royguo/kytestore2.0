#pragma once
#include <array>
#include <cstring>
#include <deque>

#include "blob_completion.h"
#include "blob_condition.h"
#include "blob_io.h"
#include "kytestore/c/io_limits.h"

namespace kytestore::blob {

// One FIFO owner per handle. Only requests already waiting behind the head
// can share I/O; submission never waits for another caller to form a batch.
class BlobHandleState : public std::enable_shared_from_this<BlobHandleState> {
 public:
  using Lease = memory::InstanceBudget::Lease;
  struct Operation {
    const char* input = nullptr;                       // Borrowed input bytes for an append.
    char* output = nullptr;                            // Borrowed output buffer for a read.
    kytestore_blob_append_result_t* append = nullptr;  // Append result supplied by the caller.
    size_t* read = nullptr;                            // Read byte count supplied by the caller.
    uint64_t offset = 0;                               // Absolute Blob offset for a read.
    size_t bytes = 0;                                  // Requested byte count.
    uint64_t* synced_end = nullptr;                    // Caller output for the durable Sync end.
  };
  BlobHandleState(std::shared_ptr<BlobRuntime> runtime, BlobId id, bool writer, Lease charge)
      : runtime_(std::move(runtime)), charge_(std::move(charge)), io_(runtime_, id, writer) {}
  Status Open() {
    BlobDeadline scope(BlobDeadline::Deadline(runtime_->directory.TimeoutUs()));
    return io_.Open();
  }
  kytestore_blob_status_t Submit(Operation op, kytestore_blob_completion_t callback) {
    const bool synchronous = !callback.done;
    const BlobDeadline::Deadline deadline(runtime_->directory.TimeoutUs());
    return CompletionWait::Run(callback, [&](kytestore_blob_completion_t done) -> kytestore_blob_status_t {
      bool inline_run = false;
      {
        std::lock_guard lock(mutex_);
        if (closing_) return {KYTESTORE_CLOSED, 0};
        if ((synchronous && InCallback() && running_) || pending_ >= 256 || op.bytes > (128ULL << 20) - reserved_)
          return {KYTESTORE_BUSY, 0};
        Lease charge(runtime_->memory);
        if (!charge.TryGrow(sizeof(Job) + 256)) return {KYTESTORE_OUT_OF_MEMORY, 0};
        jobs_.push_back({op, done, deadline, std::move(charge), {}, !synchronous});
        if (!running_) {
          inline_run = synchronous;
          if (!inline_run) {
            try {
              if (auto code = Schedule()) {
                jobs_.pop_back();
                return {code, 0};
              }
            } catch (...) {
              jobs_.pop_back();
              throw;
            }
          }
          running_ = true;
        }
        reserved_ += op.bytes;
        ++pending_;
      }
      if (inline_run) Drain(true);
      return {};
    });
  }
  // Exclude new submissions before waiting for the FIFO owner. Its last callback can still be using caller
  // buffers. A timed-out Close retains the state so the caller can finish the same close later.
  Status Close() {
    BlobDeadline scope(BlobDeadline::Deadline(runtime_->directory.TimeoutUs()));
    std::unique_lock lock(mutex_);
    if (running_ && InCallback()) return {KYTESTORE_BUSY, "cannot wait for a callback from inside a completion"};
    closing_ = true;
    if (!drained_.wait_for(lock, std::chrono::microseconds(BlobDeadline::Current().Remaining()),
                           [&] { return !running_; }))
      return {KYTESTORE_DEADLINE_EXCEEDED, "waiting for admitted Blob operations"};
    return io_.Close();
  }

 private:
  struct Job {
    Operation op;                        // Requested operation and borrowed arguments.
    kytestore_blob_completion_t done{};  // Final completion and its caller context.
    BlobDeadline::Deadline deadline;     // Deadline fixed at admission.
    Lease charge;                        // Managed memory reserved until completion.
    kytestore_blob_status_t status{};    // Result delivered to the caller.
    bool async = false;                  // Request was submitted with a callback.
  };
  static constexpr size_t kBatchJobs = 16;
  using Batch = std::array<Job, kBatchJobs>;

  kytestore_blob_status_t Execute(const Operation& op, BlobDeadline::Deadline deadline, bool speculative = false) {
    if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
    try {
      BlobDeadline scope(deadline);
      if (op.synced_end) {
        auto s = io_.Sync(*op.synced_end);
        return {s.code, s.cause_code};
      }
      auto s = op.append ? io_.Append({op.input, op.bytes}, *op.append)
                         : io_.Read(op.offset, op.output, op.bytes, *op.read, speculative);
      return {s.code, s.cause_code};
    } catch (const std::bad_alloc&) {
      return {KYTESTORE_OUT_OF_MEMORY, 0};
    } catch (...) {
      return {KYTESTORE_INTERNAL, 0};
    }
  }
  bool Compatible(const Job& first, const Job& next, size_t total) const {
    if (!first.async || !next.async || !first.op.bytes || !next.op.bytes ||
        bool(first.op.append) != bool(next.op.append) || total >= KYTESTORE_APPEND_BATCH_TARGET ||
        next.op.bytes > KYTESTORE_APPEND_BATCH_TARGET - total)
      return false;
    if (!first.op.append && next.op.offset != first.op.offset + total) return false;
    return io_.CanBatch(first.op.append != nullptr, first.op.offset, total, total + next.op.bytes);
  }
  bool RunBatch(std::span<Job> jobs, size_t bytes) {
    auto& first = jobs.front();
    auto deadline = first.deadline;
    for (const auto& job : jobs)
      if (job.deadline.ExpiresUs() < deadline.ExpiresUs()) deadline = job.deadline;
    Lease scratch(runtime_->memory);
    if (deadline.Expired() || !scratch.TryGrow(bytes + 64)) return false;
    std::unique_ptr<char[]> buffer;
    try {
      buffer.reset(new char[bytes]);
    } catch (const std::bad_alloc&) {
      return false;
    }
    kytestore_blob_append_result_t range{};
    size_t read = 0, pos = 0;
    auto op = first.op;
    op.bytes = bytes;
    if (op.append) {
      for (const auto& job : jobs) {
        std::memcpy(buffer.get() + pos, job.op.input, job.op.bytes);
        pos += job.op.bytes;
      }
      op.input = buffer.get();
      op.append = &range;
    } else {
      op.output = buffer.get();
      op.read = &read;
    }
    // An unsuccessful combined read leaves the individual calls their usual
    // stale-map refresh allowance and their own absolute deadlines.
    const auto status = Execute(op, deadline, !op.append);
    // An unresolved append may have reached every unit. Each original caller
    // gets OutcomeUnknown and its invalid range, and no payload is replayed.
    if (status.code != KYTESTORE_OK && (!op.append || status.code != KYTESTORE_OUTCOME_UNKNOWN)) return false;
    if (!op.append && read != bytes) return false;
    runtime_->metrics.Batched(bool(op.append), jobs.size());
    pos = 0;
    for (auto& job : jobs) {
      job.status = status;
      if (status.code == KYTESTORE_OK) {
        if (op.append)
          *job.op.append = {range.offset + pos, job.op.bytes};
        else {
          std::memcpy(job.op.output, buffer.get() + pos, job.op.bytes);
          *job.op.read = job.op.bytes;
        }
      }
      pos += job.op.bytes;
    }
    return true;
  }
  kytestore_status_t Schedule() {
    return BlobExecutor::Requests().Post(runtime_,
                                         [self = shared_from_this()](bool started) { self->Drain(false, started); });
  }
  void Drain(bool caller = false, bool started = true) {
    for (;;) {
      Batch batch;
      size_t count = 0, bytes = 0;
      {
        std::lock_guard lock(mutex_);
        if (jobs_.empty()) {
          running_ = false;
          drained_.notify_all();
          return;
        }
        do {
          batch[count++] = std::move(jobs_.front());
          jobs_.pop_front();
          bytes += batch[count - 1].op.bytes;
        } while (count < batch.size() && !jobs_.empty() && Compatible(batch[0], jobs_.front(), bytes));
      }
      const bool combined = started && count > 1 && RunBatch(std::span(batch).first(count), bytes);
      for (auto& job : std::span(batch).first(count)) {
        if (!started)
          job.status = {KYTESTORE_OUT_OF_MEMORY, 0};
        else if (!combined)
          job.status = Execute(job.op, job.deadline);
        const bool outer = InCallback();
        InCallback() = true;
        job.done.done(job.done.context, job.status);
        InCallback() = outer;
        std::lock_guard lock(mutex_);
        reserved_ -= job.op.bytes;
        --pending_;
        job.charge.Reset();
      }
      if (caller) {
        std::lock_guard lock(mutex_);
        if (!jobs_.empty()) {
          try {
            if (!Schedule()) return;
          } catch (const std::exception&) { /* Keep FIFO ownership if dispatch cannot allocate. */
          }
        }
      }
    }
  }
  static bool& InCallback() {
#ifdef KYTE_BLOB_DATA_CLIENT
    if (auto* task = kytestore_io_current()) return task->in_callback;
#endif
    static thread_local bool active = false;
    return active;
  }
  std::shared_ptr<BlobRuntime> runtime_;
  Lease charge_;
  BlobIo io_;
  std::mutex mutex_;
  BlobCondition drained_;
  std::deque<Job> jobs_;
  size_t pending_ = 0, reserved_ = 0;
  bool running_ = false, closing_ = false;
};
}  // namespace kytestore::blob
