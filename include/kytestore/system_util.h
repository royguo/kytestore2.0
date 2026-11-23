#pragma once
#include <charconv>
#include <cstdint>
#include <string_view>
#include <chrono>
#include <time.h>
#include <sys/syscall.h>
#include <unistd.h>

namespace kytestore {
class SystemUtil {
 public:
  static bool ValidStorageId(std::string_view id) noexcept {
    return id.size() == 32 && id.find_first_not_of("0123456789abcdef") == id.npos;
  }
  static long ThreadId() noexcept { return ::syscall(SYS_gettid); }
  static uint64_t UnixNanos() noexcept {
    timespec now{};
    if(::clock_gettime(CLOCK_REALTIME,&now)!=0 || now.tv_sec<0) return 0;
    constexpr uint64_t per_second=1000000000;
    const auto seconds=static_cast<uint64_t>(now.tv_sec);
    const auto nanos=static_cast<uint64_t>(now.tv_nsec);
    return seconds>(UINT64_MAX-nanos)/per_second ? UINT64_MAX : seconds*per_second+nanos;
  }
  static uint64_t UnixMicros() noexcept { return UnixNanos()/1000; }
  static uint64_t UnixMillis() noexcept { return UnixNanos()/1000000; }
  // ChunkServer captures this before preflight. Embedded stores capture it on first use.
  static uint64_t ProcessStartUnixNanos() noexcept {
    static const uint64_t start=UnixNanos();
    return start;
  }
  static uint64_t MonotonicNanos() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
  }
  static uint64_t MonotonicMicros() noexcept { return MonotonicNanos()/1000; }
  static bool ParseUnsigned(std::string_view text,uint64_t& value) noexcept {
    if(text.empty()) return false;
    const auto result=std::from_chars(text.data(),text.data()+text.size(),value);
    return result.ec==std::errc{} && result.ptr==text.data()+text.size();
  }
  static bool ParseCanonicalUnsigned(std::string_view text,uint64_t& value) noexcept {
    return (text.size()<=1 || text.front()!='0') && ParseUnsigned(text,value);
  }
};
}
