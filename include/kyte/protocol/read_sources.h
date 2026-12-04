#pragma once
#include <atomic>
#include <bit>
#include <cstdint>
#include <functional>
#include <string_view>

#include "kytestore/c/status.h"
#include "kytestore/splitmix64.h"
#include "kytestore/system_util.h"

namespace kyte::protocol {
// Source selection operates on physical slot ordinals from one published group.
struct ReadSources {
  // An SDK keeps the same seed across all its handles.
  static uint64_t Start() noexcept {
    static std::atomic<uint64_t> next{kytestore::SystemUtil::ProcessStartUnixNanos()};
    return next.fetch_add(1, std::memory_order_relaxed) + static_cast<uint64_t>(::getpid());
  }
  static uint64_t Rank(uint64_t seed, std::string_view disk) noexcept {
    // SplitMix64 finalization gives adjacent SDK seeds independent rendezvous rankings.
    return kytestore::SplitMix64::Mix(seed ^ uint64_t(std::hash<std::string_view>{}(disk)));
  }
  static uint64_t DiskBit(std::string_view disk) noexcept {
    return uint64_t{1} << (std::hash<std::string_view>{}(disk) % 64);
  }
  static constexpr uint64_t Mask(unsigned count) { return count >= 64 ? UINT64_MAX : (uint64_t{1} << count) - 1; }
  static constexpr uint64_t Bit(unsigned slot) { return slot < 64 ? uint64_t{1} << slot : 0; }
  static constexpr unsigned Select(uint64_t eligible, uint64_t cursor) {
    if (!eligible) return 64;
    auto skip = cursor % std::popcount(eligible);
    while (skip--) eligible &= eligible - 1;
    return std::countr_zero(eligible);
  }
  static constexpr bool Stalled(kytestore_status_t code) {
    return code == KYTESTORE_IO_TIMEOUT || code == KYTESTORE_DEADLINE_EXCEEDED || code == KYTESTORE_UNAVAILABLE;
  }
  static constexpr bool Stale(kytestore_status_t code) {
    return code == KYTESTORE_CONFLICT || code == KYTESTORE_NOT_FOUND || code == KYTESTORE_CHUNK_DELETED ||
           code == KYTESTORE_READ_PAST_END;
  }
  static constexpr bool IntegrityError(kytestore_status_t code) {
    return code == KYTESTORE_CRC_FAILED || code == KYTESTORE_INVALID_PAGE || code == KYTESTORE_CORRUPTION;
  }
  static constexpr bool SourceFailure(kytestore_status_t code) {
    return Stalled(code) || Stale(code) || IntegrityError(code) || code == KYTESTORE_IO_ERROR ||
           code == KYTESTORE_CHUNK_BROKEN;
  }
  enum class FaultScope { Range, Instance, Disk };
  static constexpr FaultScope Scope(kytestore_status_t code) {
    if (Stalled(code)) return FaultScope::Disk;
    if (code == KYTESTORE_CONFLICT || code == KYTESTORE_NOT_FOUND || code == KYTESTORE_CHUNK_DELETED ||
        code == KYTESTORE_CHUNK_BROKEN)
      return FaultScope::Instance;
    return FaultScope::Range;
  }
  static constexpr bool Formal(unsigned slot, unsigned target, unsigned width, uint64_t used) {
    return slot < width && slot != target && !(used & Bit(slot));
  }
};
}  // namespace kyte::protocol
