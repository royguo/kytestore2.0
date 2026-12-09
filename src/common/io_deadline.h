#pragma once
#include <algorithm>

#include "chunkserver/chunk_result.h"
#include "common/system_util.h"

namespace kyte::v2::local {
class IoDeadline {
 public:
  IoDeadline() = default;
  explicit IoDeadline(uint64_t timeout_us) {
    const auto now = kytestore::SystemUtil::MonotonicMicros();
    expires_ = kytestore::SystemUtil::DeadlineAfter(now, timeout_us);
  }
  uint64_t Remaining() const {
    if (expires_ == UINT64_MAX) return UINT64_MAX;
    const auto now = kytestore::SystemUtil::MonotonicMicros();
    return now < expires_ ? expires_ - now : 0;
  }
  bool Expired() const { return Remaining() == 0; }
  uint64_t ExpiresUs() const noexcept { return expires_; }
  static IoDeadline Until(uint64_t monotonic_us) noexcept {
    IoDeadline d;
    d.expires_ = monotonic_us;
    return d;
  }
  bool ExpiredAt(uint64_t now) const noexcept { return expires_ != UINT64_MAX && now >= expires_; }
  IoDeadline Capped(uint64_t timeout_us) const {
    IoDeadline limit(timeout_us);
    limit.expires_ = std::min(limit.expires_, expires_);
    return limit;
  }
  static Result Rejected() {
    Result result{Code::kDeadlineExceeded, "deadline expired before storage submission"};
    result.data_io_not_started = true;
    return result;
  }

 private:
  uint64_t expires_ = UINT64_MAX;
};
}  // namespace kyte::v2::local
