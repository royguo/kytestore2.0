#pragma once
#include <string_view>
#include <vector>

#include "kytestore/system_util.h"

namespace kyte::v2::local {
struct RtcEvent {
  std::string_view stage;  // RTC processing stage name.
  long tid;                // Operating-system thread ID observed at that stage.
};

// Owner-thread diagnostics for tests that check submission and callback placement.
// Stage names have static storage. Start reserves all memory outside the callbacks.
class RtcEventRecorder {
 public:
  const std::vector<RtcEvent>& Start() {
    events_.reserve(kMaxEvents);
    limit_ = kMaxEvents;
    return events_;
  }
  void Record(const char* stage) noexcept {
    if (events_.size() < limit_) events_.push_back({stage, kytestore::SystemUtil::ThreadId()});
  }

 private:
  static constexpr size_t kMaxEvents = 4096;
  size_t limit_ = 0;
  std::vector<RtcEvent> events_;
};
}  // namespace kyte::v2::local
