#pragma once
#include <array>
#include <string_view>

#include "kytestore/c/client.h"
#include "kytestore/system_util.h"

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
  std::array<uint64_t, kStageNames.size()> us{};
  uint64_t started_us = 0, tag = 0, offset = 0, length = 0;
  bool internal = false;
  std::string_view operation;
  uint32_t touched = 0;
  uint32_t backend_submissions = 0;
  uint64_t backend_first_submit_ns = 0, backend_last_callback_ns = 0;
  long backend_callback_tid = 0;
  bool finished = false, reported = false;
  void BackendCompletion(uint64_t submitted_ns, uint64_t completed_ns) noexcept {
    // Pipelined submissions may complete in a different order.
    if (backend_submissions == 0 || submitted_ns < backend_first_submit_ns) backend_first_submit_ns = submitted_ns;
    ++backend_submissions;
    backend_last_callback_ns = completed_ns;
    backend_callback_tid = SystemUtil::ThreadId();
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
  std::string_view node_id, disk_id;
  uint64_t chunk_id = 0, unique_id = 0;
  kytestore_trace_options_t trace{};
  Timings* timings = nullptr;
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
