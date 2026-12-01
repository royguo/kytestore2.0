#pragma once
#include <algorithm>

#include "kyte/meta/types.h"
#include "kyte/root/membership.h"
#include "kytestore/client/chunk_profile.h"

namespace kyte::meta {
struct ServiceOptions {
  uint64_t session_lease_us = 60000000;  // Writer session lifetime in microseconds.
  uint64_t claim_lease_us = 5000000;     // Lifetime of a worker claim in microseconds.
  uint64_t unit_capacity =
      kytestore::client::ChunkCreateProfile::kDefaultCapacityBytes;  // Default usable bytes in one physical Chunk.
  uint64_t redo_capacity =
      kytestore::client::ChunkCreateProfile::kDefaultCapacityBytes;  // Maximum bytes available to one redo Chunk.
  uint32_t writer_group_window = GroupGrant::kMaxWindow;  // Upper bound on adaptive grants. Zero publishes each Group.
  uint32_t page_size = 64;                                // Default number of entries in a metadata page.
  bool enable_uaw = true;                                 // Allow EC_UAW allocations.
  uint64_t missing_chunk_grace_us = 60'000'000;  // Minimum failure duration before spare replacement in microseconds.
  uint64_t placement_refresh_us = 5'000'000;     // Interval between placement-directory refreshes in microseconds.
  uint64_t id_batch_size =
      1'000'000;  // IDs per background refill. A wider contiguous request raises that refill's size.
  uint64_t id_low_watermark = 100'000;  // Remaining IDs that trigger prefetch. Zero refills on exhaustion.
  static constexpr unsigned kMaxPhysicalInflight = 128;  // Maximum outstanding MS physical packets across all disks.
  static constexpr unsigned kPressureClaimIntervalMs = 250;  // Minimum time between claims under foreground pressure.
  static constexpr uint32_t kMaxWorkClaim = 256;  // Maximum tickets in one physical claim transaction and local page.
  static constexpr unsigned kPressureClaimTickets = 32;  // Maximum tickets per claim while the foreground pool is busy.
  unsigned physical_max_inflight = kMaxPhysicalInflight;  // Concurrent physical packets per MS, independent of SDK I/O.
  static constexpr unsigned kPhysicalPerDisk = 2;  // Concurrent maintenance calls admitted per healthy target disk.
  static constexpr uint64_t kMaxPlacementRefreshUs = 60'000'000;
  static constexpr uint64_t kWorkRetryMaxUs = 30'000'000;
  static constexpr uint64_t kUnboundProbeRetryMaxUs = 1'800'000'000;
  constexpr uint64_t PlacementWalkBudgetUs() const noexcept {
    return std::max(root::LeasePolicy::kRpcTimeoutUs, 2 * placement_refresh_us);
  }
  bool Valid() const;
};

}  // namespace kyte::meta
