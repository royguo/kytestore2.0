#pragma once
#include <cstdint>

namespace kytestore {
// A reproducible integer sequence for sampling and deterministic tests.
class SplitMix64 {
 public:
  static constexpr uint64_t kIncrement = UINT64_C(0x9e3779b97f4a7c15);
  static constexpr uint64_t Mix(uint64_t value) noexcept {
    value = (value ^ (value >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
    value = (value ^ (value >> 27)) * UINT64_C(0x94d049bb133111eb);
    return value ^ (value >> 31);
  }
  explicit constexpr SplitMix64(uint64_t seed) noexcept : state_(seed) {}
  // The caller supplies a nonzero bound. Reject the incomplete residue interval.
  uint64_t Below(uint64_t bound) noexcept {
    const uint64_t threshold = -bound % bound;
    uint64_t value;
    do {
      state_ += kIncrement;
      value = Mix(state_);
    } while (value < threshold);
    return value % bound;
  }

 private:
  uint64_t state_;
};
}  // namespace kytestore
