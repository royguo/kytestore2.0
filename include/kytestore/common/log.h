#pragma once
#include <atomic>
#include <cstdarg>
#include <cstdint>
#include <optional>
#include <string_view>

#include "kytestore/common/system_util.h"

namespace kytestore::logging {
enum class Level { INFO, WARNING, ERROR, OFF };
void SetProcessIdentity(std::string_view node, std::string_view disk) noexcept;
void SetLevel(Level level) noexcept;
bool Enabled(Level level) noexcept;
// Per-call-site state. A relaxed CAS elects one caller; suppressed calls do not
// format messages, allocate memory or acquire an output lock.
class RateLimit {
 public:
  bool Allow(uint64_t now_ns, uint64_t interval_ns) noexcept {
    auto next = next_.load(std::memory_order_relaxed);
    if (now_ns < next) return false;
    const auto until = SystemUtil::DeadlineAfter(now_ns, interval_ns);
    return next_.compare_exchange_strong(next, until, std::memory_order_relaxed);
  }

 private:
  std::atomic<uint64_t> next_{0};
};
struct Fields {
  std::optional<uint64_t> unique_id;  // Local physical Chunk incarnation for log context.
  std::string_view node_id{};         // Stable node identity for log context.
  std::string_view disk_id{};         // Stable disk identity for log context.
};
void WriteV(Level, const char* file, int line, const Fields&, const char* format, va_list args) noexcept;
void Write(Level, const char* file, int line, const Fields&, const char* format, ...) noexcept
    __attribute__((format(printf, 5, 6)));
void Write(Level, const char* file, int line, const char* format, ...) noexcept __attribute__((format(printf, 4, 5)));
}  // namespace kytestore::logging

#define LOG(level, ...)                                                                                 \
  do {                                                                                                  \
    if (::kytestore::logging::Enabled(::kytestore::logging::Level::level))                              \
      ::kytestore::logging::Write(::kytestore::logging::Level::level, __FILE__, __LINE__, __VA_ARGS__); \
  } while (false)
#define LOG_EVERY_N_SECONDS(level, seconds, ...)                                                                  \
  do {                                                                                                            \
    if (::kytestore::logging::Enabled(::kytestore::logging::Level::level)) {                                      \
      static ::kytestore::logging::RateLimit kytestore_log_rate;                                                  \
      if (kytestore_log_rate.Allow(::kytestore::SystemUtil::MonotonicNanos(), uint64_t(seconds) * 1000000000ULL)) \
        ::kytestore::logging::Write(::kytestore::logging::Level::level, __FILE__, __LINE__, __VA_ARGS__);         \
    }                                                                                                             \
  } while (false)
