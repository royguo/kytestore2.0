#pragma once
#include <array>
#include <string_view>

#include "common/system_util.h"
#include "kytestore/c/client.h"

namespace kytestore::tracing {
enum class Stage : size_t {
  Validate,
  Receive,
  RequestCrc,
  WriterWait,
  Chunk,
  TailWait,
  TailRead,
  PageWork,
  DmaAcquire,
  BackendIo,
  IoResume,
  ResponseCrc,
  Send,
  Admission,
  Dispatch,
  JournalWait,
  JournalIo,
  RepairSource,
  RepairBudget,
  Header,
  IoQueue,
  StorageMeta,
  Count
};
inline constexpr std::array<std::string_view, size_t(Stage::Count)> kStageNames = {
    "validate",      "receive",   "request_crc", "writer_wait",  "chunk",      "tail_wait",
    "tail_read",     "page_work", "dma_acquire", "backend_io",   "io_resume",  "response_crc",
    "send",          "admission", "dispatch",    "journal_wait", "journal_io", "repair_source",
    "repair_budget", "header",    "io_queue",    "storage_meta"};
struct Timings {
  std::array<uint64_t, kStageNames.size()> us{};  // Elapsed microseconds by request stage.
  uint64_t started_us = 0;                        // Monotonic start time in microseconds.
  uint64_t tag = 0;                               // RPC request correlation tag.
  uint64_t offset = 0;                            // Requested logical byte offset.
  uint64_t length = 0;                            // Requested payload bytes.
  bool internal = false;                          // Request is internal repair or maintenance traffic.
  std::string_view operation;                     // RPC operation associated with these timings.
  uint32_t touched = 0;                           // Stages for which timing was recorded.
  uint64_t page_copy_bytes = 0;                   // Bytes copied by the Chunk page layout on this request.
  uint64_t staging_copy_bytes = 0;                // Bytes copied between request pages and storage staging buffers.
  uint32_t backend_submissions = 0;               // Number of backend submissions.
  uint64_t backend_first_submit_ns = 0;           // First backend submission timestamp in nanoseconds.
  uint64_t backend_last_callback_ns = 0;          // Last observed storage callback timestamp in nanoseconds.
  long backend_callback_tid = 0;                  // OS thread delivering that callback.
  bool finished = false;                          // Timing has finished for this request.
  bool reported = false;                          // The trace has already been reported.
  void BackendCompletion(uint64_t submitted_ns, uint64_t completed_ns) noexcept {
    // Pipelined submissions may complete in a different order.
    if (backend_submissions == 0 || submitted_ns < backend_first_submit_ns) backend_first_submit_ns = submitted_ns;
    ++backend_submissions;
    backend_last_callback_ns = completed_ns;
    backend_callback_tid = SystemUtil::ThreadId();
  }
  static bool ShouldReport(const kytestore_trace_options_t& policy, uint64_t elapsed_us) noexcept {
    // Strict threshold in milliseconds without overflowing on very large wire values.
    return policy.trace_id && (policy.force_log || (policy.max_timeout_ms && elapsed_us &&
                                                    (elapsed_us - 1) / 1000 >= policy.max_timeout_ms));
  }
  void Report(const char* code, const char* phase, uint64_t send_started = 0) noexcept;
  static_assert(kStageNames.size() <= 32);
  void Add(Stage stage, uint64_t elapsed) noexcept {
    us[size_t(stage)] += elapsed;
    touched |= uint32_t{1} << size_t(stage);
  }
};
// The owner of a scope keeps the identity strings alive until all synchronous work returns.
struct Context {
  std::string_view node_id;           // Stable serving node identity.
  std::string_view disk_id;           // Stable serving disk identity.
  uint64_t chunk_id = 0;              // Logical Chunk in this request.
  uint64_t unique_id = 0;             // Expected or observed physical incarnation.
  kytestore_trace_options_t trace{};  // Caller-supplied trace options.
  Timings* timings = nullptr;         // Optional timing sink for this request.
  static Context* Current() noexcept;
  static Timings* CurrentTimings() noexcept {
    const auto* ctx = Current();
    return ctx ? ctx->timings : nullptr;
  }
  static kytestore_trace_options_t Options(const Context* current = Current()) noexcept;
  static kytestore_trace_options_t ExchangeCallerTrace(kytestore_trace_options_t) noexcept;
  static void ObserveInstance(uint64_t chunk, uint64_t uid) noexcept {
    if (auto* ctx = Current(); ctx && ctx->chunk_id == chunk) ctx->unique_id = uid;
  }
  using Lookup = Context* (*)() noexcept;
  static void SetFiberLookup(Lookup) noexcept;
  static Context* SetNative(Context*) noexcept;
};
class StageTimer {
 public:
  explicit StageTimer(Stage stage) noexcept : StageTimer(Context::CurrentTimings(), stage) {}
  StageTimer(Timings* times, Stage stage) noexcept
      : stage_(stage), times_(times), start_(times ? SystemUtil::MonotonicMicros() : 0) {}
  ~StageTimer() { Stop(); }
  StageTimer(const StageTimer&) = delete;
  StageTimer& operator=(const StageTimer&) = delete;
  void Stop() noexcept {
    if (times_) {
      times_->Add(stage_, SystemUtil::MonotonicMicros() - start_);
      times_ = nullptr;
    }
  }

 private:
  Stage stage_;
  Timings* times_;
  uint64_t start_;
};
}  // namespace kytestore::tracing
