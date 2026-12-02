#pragma once

#include "kytestore/splitmix64.h"

namespace kyte::meta {
// Stable catalog partition for physical work. Every slot of one Group belongs to the same bucket.
// Nearby allocated IDs share a bucket so one receipt commits adjacent ticket and Group rows. Mixing the
// band number distributes reservations even when independent writers obtain fixed-stride ID windows.
struct GroupClaimPolicy {
  static constexpr unsigned kDefaultWorkers = 1;  // Global due-order scan for an unconfigured MS.
  static constexpr unsigned kBuckets = 16;        // Stored bucket domain, independent of process configuration.
  static constexpr unsigned kIdsPerBand = 256;
  static constexpr unsigned Bucket(uint64_t group_id) noexcept {
    return kytestore::SplitMix64::Mix(group_id / kIdsPerBand) % kBuckets;
  }
};
}  // namespace kyte::meta
