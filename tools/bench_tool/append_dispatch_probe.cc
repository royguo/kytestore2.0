#include "common/append_dispatch_probe.h"

#include <array>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <memory>

namespace kytestore::benchmarks {
class AppendDispatchCapture {
 public:
  AppendDispatchCapture() {
    const char* path = std::getenv("KYTE_BENCH_APPEND_TRACE");
    if (!path || !*path) return;
    file_ = std::fopen(path, "wx");
    if (!file_) Fail("create trace");
    rows_ = std::make_unique<Row[]>(kCapacity);
  }
  ~AppendDispatchCapture() {
    if (!file_) return;
    const auto count = next_.load(std::memory_order_relaxed);
    if (count > kCapacity) Fail("trace capacity exceeded");
    std::fputs("time_ns,stage,id,offset,a,b,c,d\n", file_);
    for (size_t i = 0; i < count; ++i) {
      const auto& r = rows_[i];
      std::fprintf(file_, "%" PRIu64 ",%s", r.time_ns, kNames.at(static_cast<size_t>(r.stage)));
      for (const auto field : r.fields) std::fprintf(file_, ",%" PRIu64, field);
      std::fputc('\n', file_);
    }
    if (std::ferror(file_) || std::fclose(file_)) Fail("write trace");
  }
  void Record(AppendProbeStage stage, const std::array<uint64_t, 6>& fields) noexcept {
    if (!file_) return;
    const auto index = next_.fetch_add(1, std::memory_order_relaxed);
    if (index < kCapacity) {
      const auto now = std::chrono::steady_clock::now().time_since_epoch();
      rows_[index] = {static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(now).count()), stage,
                      fields};
    }
  }

 private:
  struct Row {
    uint64_t time_ns;                // SDK process monotonic clock in nanoseconds.
    AppendProbeStage stage;          // Stage defining how the numeric fields are interpreted.
    std::array<uint64_t, 6> fields;  // Object ID, byte offset and four stage-specific values.
  };
  static constexpr size_t kCapacity = 1U << 18;
  static constexpr std::array kNames{"encode",     "fanout",   "issue",    "returned", "joined", "queued", "permit_in",
                                     "permit_out", "selected", "released", "sending",  "sent",   "header"};
  static_assert(kNames.size() == static_cast<size_t>(AppendProbeStage::Header) + 1);
  [[noreturn]] static void Fail(const char* what) {
    std::fprintf(stderr, "append dispatch capture failed: %s\n", what);
    std::_Exit(EXIT_FAILURE);
  }
  FILE* file_ = nullptr;
  std::unique_ptr<Row[]> rows_;
  std::atomic<size_t> next_{};
};

// Preloading confines capture to the writer process. The SDK joins all jobs before process exit.
static AppendDispatchCapture capture;
extern "C" __attribute__((visibility("default"))) void kyte_bench_append_event(AppendProbeStage stage, uint64_t id,
                                                                               uint64_t offset, uint64_t a, uint64_t b,
                                                                               uint64_t c, uint64_t d) noexcept {
  capture.Record(stage, {id, offset, a, b, c, d});
}
}  // namespace kytestore::benchmarks
