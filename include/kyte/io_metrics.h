#pragma once
#include <array>
#include <cstdint>
#include <span>
#include <string_view>

#include "kyte/handle_cache.h"
#include "kyte/metadata_budget.h"
#include "kytestore/metrics/queue.h"
#include "kytestore/request_context.h"

namespace kyte::v2::local {
// Fixed, owner-confined data model. No labels, allocation or TLS in the IO path.
using IoStage = kytestore::tracing::Stage;
enum class IoCounter : size_t {
  ReceiveBytes,
  SendBytes,
  PageCopyBytes,
  StagingCopyBytes,
  TailHits,
  TailMisses,
  DmaWaits,
  ReadBytes,
  WriteBytes,
  IoErrors,
  TailCacheFillBytes,
  Count
};
struct IoHistogram {
  static constexpr std::array<uint64_t, 7> kBoundsUs = {1, 10, 100, 1000, 10000, 100000, UINT64_MAX};
  std::array<uint64_t, kBoundsUs.size()> buckets{};
  uint64_t count = 0, sum_us = 0;
  void Observe(uint64_t us) noexcept {
    size_t i = 0;
    while (us > kBoundsUs[i]) ++i;
    ++buckets[i];
    ++count;
    sum_us += us;
  }
};
struct IoOperationMetrics {
  static constexpr std::array<std::string_view, 2> kOperations = {"append", "read"};
  // Only the original IO stages contribute to sampled metrics. Control-plane
  // stages live in explicitly requested per-RPC traces.
  static constexpr auto kStages = std::span(kytestore::tracing::kStageNames).first<size_t(IoStage::Send) + 1>();
  static constexpr std::array<std::string_view, size_t(IoCounter::Count)> kCounters = {
      "receive_bytes",        "send_bytes", "page_copy_bytes", "staging_copy_bytes", "tail_hits",
      "tail_misses",          "dma_waits",  "read_bytes",      "write_bytes",        "io_errors",
      "tail_cache_fill_bytes"};
  std::array<IoHistogram, kStages.size()> stages{};
  std::array<uint64_t, size_t(IoCounter::Count)> counters{};
  uint64_t sampled_requests = 0;
};
struct BlobCreateMetrics {
  uint64_t inflight = 0, peak = 0, limit = 0, rejected = 0;
};
struct IoResourceMetrics {
  MetadataStats metadata;
  std::optional<DiskAllocationSpace> disk_allocation;
  unsigned stop_writing_capacity_rate = 0;
  uint64_t watermark_rejections = 0;
  HandleCacheMetrics handles;
  BlobCreateMetrics blob_creates;
  kytestore::metrics::QueueSnapshot dma_wait, io_wait, io_pending, io_resume, tail_wait;
  uint64_t dma_live = 0, dma_capacity = 0, dma_waits = 0;
  uint64_t request_dma_bytes = 0, request_dma_peak_bytes = 0, request_dma_capacity_bytes = 0;
  uint64_t request_dma_resident_bytes = 0, request_dma_rejected = 0;
  // Gaps between polls while sampled data IO is pending; excludes idle sleep.
  uint64_t poll_gap_count = 0, poll_gap_sum_us = 0, poll_gap_max_us = 0;
};
class IoTrace {
 public:
  IoTrace(IoOperationMetrics* metrics, bool sampled) : metrics_(metrics), sampled_(metrics && sampled) {
    if (sampled_) times_.fill(0);
  }
  IoTrace(const IoTrace&) = delete;
  IoTrace& operator=(const IoTrace&) = delete;
  ~IoTrace() {
    if (!sampled_) return;
    ++metrics_->sampled_requests;
    for (size_t i = 0; i < times_.size(); ++i)
      if (touched_ & (1u << i)) metrics_->stages[i].Observe(times_[i]);
  }
  kytestore::tracing::Timings* detail() const noexcept { return detail_; }
  void Detail(kytestore::tracing::Timings* detail) noexcept { detail_ = detail; }
  bool metrics_sampled() const noexcept { return sampled_; }
  bool sampled() const noexcept { return sampled_ || detail_; }
  static uint64_t Now(const IoTrace* trace) noexcept {
    return trace && trace->sampled() ? kytestore::SystemUtil::MonotonicMicros() : 0;
  }
  static void Add(IoTrace* trace, IoCounter counter, uint64_t n = 1) noexcept {
    if (trace && trace->metrics_) trace->metrics_->counters[size_t(counter)] += n;
  }
  // Backend IO / resume are per submission histograms; other stages accumulate
  // once per sampled request, including failures. Nested stages are not additive.
  void Elapsed(IoStage stage, uint64_t started, uint64_t ended) noexcept {
    const auto i = size_t(stage), us = ended - started;
    if (detail_) detail_->Add(stage, us);
    if (!sampled_ || i >= times_.size()) return;
    if (stage == IoStage::BackendIo || stage == IoStage::IoResume)
      metrics_->stages[i].Observe(us);
    else {
      times_[i] += us;
      touched_ |= 1u << i;
    }
  }

 private:
  IoOperationMetrics* metrics_;
  bool sampled_;
  kytestore::tracing::Timings* detail_ = nullptr;
  uint32_t touched_ = 0;
  // Only a sampled request reads or accumulates these metric buckets.
  std::array<uint64_t, IoOperationMetrics::kStages.size()> times_;
};
class IoStageScope {
 public:
  IoStageScope(IoTrace* trace, IoStage stage)
      : trace_(trace && trace->sampled() ? trace : nullptr),
        stage_(stage),
        start_(trace_ ? kytestore::SystemUtil::MonotonicMicros() : 0) {}
  IoStageScope(const IoStageScope&) = delete;
  IoStageScope& operator=(const IoStageScope&) = delete;
  ~IoStageScope() { Stop(); }
  void Stop() noexcept {
    if (trace_) {
      trace_->Elapsed(stage_, start_, kytestore::SystemUtil::MonotonicMicros());
      trace_ = nullptr;
    }
  }
  uint64_t started_us() const noexcept { return start_; }

 private:
  IoTrace* trace_;
  IoStage stage_;
  uint64_t start_;
};
}  // namespace kyte::v2::local
