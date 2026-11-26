#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "kytestore/c/io_limits.h"

namespace kyte {

enum class AdmissionTraffic : size_t { Control, Read, Write, Count };
inline constexpr std::array<std::string_view, 3> kAdmissionTrafficNames{"control", "read", "write"};
static_assert(kAdmissionTrafficNames.size() == static_cast<size_t>(AdmissionTraffic::Count));

struct AdmissionRate {
  bool operator==(const AdmissionRate&) const = default;
  uint64_t max_qps = 200000;
  uint64_t mib_per_second = 0;
};

struct AdmissionConfig {
  bool operator==(const AdmissionConfig&) const = default;
  // Observation window for successful RPC latency.
  uint64_t sample_window_us = 10000000;
  // 1.5 GiB/s of 4 KiB reads needs 393,216 requests/s.
  AdmissionRate control{}, read{500000, 1536}, write{.mib_per_second = 500};
  const AdmissionRate& Rate(AdmissionTraffic traffic) const noexcept {
    if (traffic == AdmissionTraffic::Read) return read;
    if (traffic == AdmissionTraffic::Write) return write;
    return control;
  }
  uint64_t max_inflight = 4096;
  uint64_t max_inflight_bytes = KYTESTORE_DEFAULT_INFLIGHT_BYTES;
};

enum class AdmissionOutcome { Success, Failure, Neutral };

enum class AdmissionDecision { Accepted, RateLimited, BandwidthLimited, InflightLimited, MemoryLimited, Invalid };
inline constexpr std::array<std::string_view, 6> kAdmissionDecisionNames{"accepted", "rate",   "bandwidth",
                                                                         "inflight", "memory", "invalid"};
static_assert(kAdmissionDecisionNames.size() == static_cast<size_t>(AdmissionDecision::Invalid) + 1);

class AdmissionController;
struct AdmissionTicket {
  AdmissionTicket() = default;
  AdmissionTicket(const AdmissionTicket&) = delete;
  AdmissionTicket& operator=(const AdmissionTicket&) = delete;

 private:
  friend class AdmissionController;
  AdmissionController* owner = nullptr;
  AdmissionTicket* previous = nullptr;
  AdmissionTicket* next = nullptr;
  uint64_t started_us = 0;
  uint64_t bytes = 0;
};

struct AdmissionSnapshot {
  uint64_t accepted = 0;
  uint64_t rejected = 0;
  uint64_t completed = 0;
  uint64_t failed = 0;
  uint64_t neutral = 0;
  uint64_t inflight = 0;
  uint64_t inflight_bytes = 0;
  uint64_t samples = 0;
  double avg_us = 0;
  double variance_us2 = 0;
  uint64_t p99_us = 0;
  double jitter_ratio = 0;
  uint64_t oldest_age_us = 0;
  struct Throttled {
    uint64_t qps = 0, bandwidth = 0;
  };
  std::array<Throttled, kAdmissionTrafficNames.size()> throttled{};
};

// All methods and tickets belong to one OS/Photon owner thread. No locks, yields,
// clock reads or allocations in the request path. Caller provides monotonic us.
// A ticket must remain alive at a stable address until Complete, even on timeout.
class AdmissionController {
 public:
  explicit AdmissionController(const AdmissionConfig& config = {}, uint64_t now_us = 0);
  AdmissionController(const AdmissionController&) = delete;
  AdmissionController& operator=(const AdmissionController&) = delete;
  static bool ValidateConfig(const AdmissionConfig&, std::string* reason = nullptr);
  bool UpdateConfig(const AdmissionConfig&, uint64_t now_us);
  const AdmissionConfig& config() const { return config_; }
  AdmissionDecision TryAcquire(uint64_t now_us, uint64_t reserved_bytes, AdmissionTicket*,
                               AdmissionTraffic traffic = AdmissionTraffic::Control, uint64_t payload_bytes = 0);
  bool Complete(AdmissionTicket*, uint64_t now_us, bool success = true);
  bool Complete(AdmissionTicket*, uint64_t now_us, AdmissionOutcome);
  void Tick(uint64_t now_us);
  AdmissionSnapshot snapshot() const { return snapshot_; }

 private:
  struct Window {
    uint64_t count = 0;
    uint64_t min_latency = UINT64_MAX;
    uint64_t max_latency = 0;
    double sum = 0;
    double sum_squares = 0;
    std::array<uint64_t, 512> histogram{};
  };
  static size_t Bucket(uint64_t latency);
  static uint64_t BucketUpper(size_t bucket);
  static uint64_t Percentile99(const Window&);
  void AddSample(uint64_t latency);
  struct RateBucket {
    static constexpr double ByteBurst(const AdmissionRate& limit) {
      return double((limit.mib_per_second << 20) / 1000);
    }
    double requests = 0, bytes = 0;
    uint64_t updated = 0, next_request = 0;
    void Refill(const AdmissionRate&, uint64_t now);
    void Configure(const AdmissionRate& old, const AdmissionRate& next, uint64_t now);
    AdmissionDecision Admit(const AdmissionRate&, uint64_t now, uint64_t payload);
  };
  void RefreshStats();
  AdmissionDecision Reject(AdmissionDecision);
  AdmissionConfig config_;
  AdmissionSnapshot snapshot_;
  std::array<Window, 10> windows_{};
  size_t current_ = 0;
  uint64_t slice_us_ = 1000000;
  uint64_t next_tick_us_ = 1000000;
  uint64_t last_now_us_ = 0;
  std::array<RateBucket, kAdmissionTrafficNames.size()> rates_{};
  AdmissionTicket* head_ = nullptr;
  AdmissionTicket* tail_ = nullptr;
};
}  // namespace kyte
