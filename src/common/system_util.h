#pragma once
#include <pthread.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

namespace kytestore {
class SystemUtil {
 public:
  // Decode the two most-significant-first words of a canonical, lowercase 128-bit identity.
  static bool ParseStorageId(std::string_view id, uint64_t& high, uint64_t& low) noexcept {
    if (id.size() != 32) return false;
    uint64_t h = 0, l = 0;
    unsigned invalid = 0;
    for (size_t i = 0; i < 16; ++i) {
      const auto a = kNibble[static_cast<unsigned char>(id[i])];
      const auto b = kNibble[static_cast<unsigned char>(id[16 + i])];
      h = (h << 4) | a;
      l = (l << 4) | b;
      invalid |= a | b;
    }
    if (invalid > 15) return false;
    high = h;
    low = l;
    return true;
  }
  static bool ValidStorageId(std::string_view id) noexcept {
    uint64_t high, low;
    return ParseStorageId(id, high, low);
  }
  // The caller provides 32 writable characters. Wire encodings and the public C API own their terminators.
  static void FormatStorageId(uint64_t high, uint64_t low, char* out) noexcept {
    for (size_t i = 0; i < 8; ++i) {
      std::memcpy(out + 14 - 2 * i, kHexByte[uint8_t(high)].data(), 2);
      std::memcpy(out + 30 - 2 * i, kHexByte[uint8_t(low)].data(), 2);
      high >>= 8;
      low >>= 8;
    }
  }
  static bool RandomStorageId(std::string& out) {
    std::array<unsigned char, 16> bytes;
    if (::getentropy(bytes.data(), bytes.size()) != 0) return false;
    out.resize(2 * bytes.size());
    for (size_t i = 0; i < bytes.size(); ++i) std::memcpy(out.data() + 2 * i, kHexByte[bytes[i]].data(), 2);
    return true;
  }
  static size_t NativeThreadStackBytes() noexcept {
    pthread_attr_t attr;
    if (pthread_attr_init(&attr) != 0) return SIZE_MAX;
    size_t bytes = 0;
    const auto error = pthread_attr_getstacksize(&attr, &bytes);
    pthread_attr_destroy(&attr);
    return error ? SIZE_MAX : bytes;
  }
  static long ThreadId() noexcept { return ::syscall(SYS_gettid); }
  // Unix epoch time for durable timestamps. Return zero if the wall clock is unavailable or precedes the epoch.
  static uint64_t UnixNanos() noexcept {
    timespec now{};
    if (::clock_gettime(CLOCK_REALTIME, &now) != 0 || now.tv_sec < 0) return 0;
    constexpr uint64_t per_second = 1000000000;
    const auto seconds = static_cast<uint64_t>(now.tv_sec);
    const auto nanos = static_cast<uint64_t>(now.tv_nsec);
    return seconds > (UINT64_MAX - nanos) / per_second ? UINT64_MAX : seconds * per_second + nanos;
  }
  static uint64_t UnixMicros() noexcept { return UnixNanos() / 1000; }
  static uint64_t UnixMillis() noexcept { return UnixNanos() / 1000000; }
  // ChunkServer captures this before preflight. Embedded stores capture it on first use.
  static uint64_t ProcessStartUnixNanos() noexcept {
    static const uint64_t start = UnixNanos();
    return start;
  }
  // Add a duration to an absolute time in the same units, saturating at the largest representable deadline.
  static constexpr uint64_t DeadlineAfter(uint64_t now, uint64_t duration) noexcept {
    return duration > UINT64_MAX - now ? UINT64_MAX : now + duration;
  }
  // A process-local monotonic clock for elapsed time, deadlines and rate limiting.
  static uint64_t MonotonicNanos() noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
  }
  static uint64_t MonotonicMicros() noexcept { return MonotonicNanos() / 1000; }
  static uint64_t MonotonicMillis() noexcept { return MonotonicNanos() / 1000000; }
  static bool ParseUnsigned(std::string_view text, uint64_t& value) noexcept {
    if (text.empty()) return false;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
    return result.ec == std::errc{} && result.ptr == text.data() + text.size();
  }
  static bool ParseCanonicalUnsigned(std::string_view text, uint64_t& value) noexcept {
    return (text.size() <= 1 || text.front() != '0') && ParseUnsigned(text, value);
  }

 private:
  static constexpr std::string_view kHexDigits = "0123456789abcdef";
  static constexpr auto kNibble = [] {
    std::array<uint8_t, 256> table{};
    table.fill(0xff);
    for (size_t i = 0; i < kHexDigits.size(); ++i) table[static_cast<unsigned char>(kHexDigits[i])] = i;
    return table;
  }();
  static constexpr auto kHexByte = [] {
    std::array<std::array<char, 2>, 256> table{};
    for (size_t i = 0; i < table.size(); ++i) table[i] = {kHexDigits[i >> 4], kHexDigits[i & 15]};
    return table;
  }();
};
}  // namespace kytestore
