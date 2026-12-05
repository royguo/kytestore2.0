#pragma once
#include <cstddef>

namespace kyte::meta {
// Preferences apply only after admission and failure-domain constraints.
struct GrantPlacementOptions {
  bool reuse_disks = false;          // Rotate preferred targets across Groups in one writer grant.
  unsigned preferred_percent = 50;   // Percentage of each Group eligible for reuse, rounded down.
  unsigned candidates_per_slot = 4;  // Distinct nodes sampled per physical slot, subject to the protocol width.
  constexpr bool Valid() const noexcept {
    return preferred_percent >= 1 && preferred_percent <= 75 && candidates_per_slot >= 2 && candidates_per_slot <= 16;
  }
  constexpr size_t PreferredSlots(size_t width) const noexcept { return width * preferred_percent / 100; }
};
}  // namespace kyte::meta
