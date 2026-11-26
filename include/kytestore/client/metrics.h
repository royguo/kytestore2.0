#pragma once
#include <array>
#include <string>
#include <string_view>

#include "kytestore/c/client_metrics.h"
#include "kytestore/system_util.h"

namespace kytestore::client {
using ClientMetricsSnapshot = kytestore_client_metrics_t;
enum class ClientOperation { Create, Append, Read, Info, Trim, Seal, Delete, MarkReadOnly, Freeze, Sync };
class ClientMetrics {
 public:
  static constexpr std::array<uint64_t, KYTESTORE_CLIENT_METRICS_BUCKETS> kBoundsUs = {
      1, 10, 100, 500, 1000, 5000, 10000, 50000, 100000, UINT64_MAX};
  static constexpr std::array<std::string_view, 2> kOperations = {"append", "read"};
  static constexpr std::array<std::string_view, KYTESTORE_CLIENT_REQUEST_STAGES> kRequestStages = {
      "bridge_wait", "prepare", "queue_wait", "execute", "caller_resume", "total"};
  static constexpr std::array<std::string_view, KYTESTORE_CLIENT_GROUP_STAGES> kGroupStages = {
      "select", "dispatch",      "prepare",       "request_crc", "request_crc_work",
      "send",   "response_wait", "response_body", "response_crc"};
  static size_t Index(ClientOperation op) noexcept {
    return op == ClientOperation::Append ? 0 : op == ClientOperation::Read ? 1 : kOperations.size();
  }
  static void Observe(kytestore_client_histogram_t& h, uint64_t us) noexcept {
    size_t i = 0;
    while (us > kBoundsUs[i]) ++i;
    ++h.buckets[i];
    ++h.count;
    h.sum_us += us;
  }
  static std::string OpenMetrics(const ClientMetricsSnapshot&);
};
// Lives on a dispatched Group; never shared with producer threads. Commit to
// the snapshot only under the existing bridge lock at completion.
struct ClientGroupTrace {
  bool sampled = false;                                      // This group was selected for tracing.
  uint32_t touched = 0;                                      // Stage-presence markers for the recorded timing slots.
  std::array<uint64_t, KYTESTORE_CLIENT_GROUP_STAGES> us{};  // Elapsed microseconds by client group stage.
  uint64_t* Time(size_t stage) noexcept {
    if (!sampled) return nullptr;
    touched |= 1u << stage;
    return &us[stage];
  }
};
class ClientStageScope {
 public:
  explicit ClientStageScope(uint64_t* sum) : sum_(sum), start_(sum ? SystemUtil::MonotonicMicros() : 0) {}
  ClientStageScope(ClientGroupTrace* trace, size_t stage) : ClientStageScope(trace ? trace->Time(stage) : nullptr) {}
  ~ClientStageScope() { Stop(); }
  ClientStageScope(const ClientStageScope&) = delete;
  void Stop() noexcept {
    if (sum_) {
      *sum_ += SystemUtil::MonotonicMicros() - start_;
      sum_ = nullptr;
    }
  }

 private:
  uint64_t* sum_;
  uint64_t start_;
};
}  // namespace kytestore::client
