#pragma once
#include <array>
#include <cstdint>
#include <string>
#include <string_view>

#include "kytestore/chunk_options.h"
#include "kytestore/chunk_state.h"
#include "kytestore/client/chunk_profile.h"

namespace kytestore::client {
// Shared internal Client model; public SDK/C ABI convert at their boundaries.
struct AppendObservation {
  uint64_t chunk_id = 0, observed_eof = UINT64_MAX, unique_id = 0;
};
inline kytestore_append_info_t AppendInfo(uint64_t id, uint64_t expect_offset, uint64_t length) {
  kytestore_append_info_t value{};
  value.chunk_id = id;
  value.expect_offset = expect_offset;
  value.request_length = length;
  value.observed_eof = value.assigned_offset = value.rpc_expect_offset = UINT64_MAX;
  return value;
}
enum class RepairKind : uint64_t { Pages, WholeChunk, InstallReplica, MissingTail };
inline constexpr std::array<std::string_view, 4> kRepairNames{"pages", "whole", "install", "missing_tail"};
struct ChunkRepairRequest {
  // The target binds its current local instance when it admits the repair.
  uint64_t chunk_id = 0;
  RepairKind kind = RepairKind::Pages;
  // Zero-based data pages, excluding header/footer. WholeChunk uses {0,0}.
  uint64_t first_page = 0, page_count = 0;
  static constexpr uint64_t kDefaultTimeoutUs = 300000000, kMaxTimeoutUs = 3600000000ULL;
  uint64_t timeout_us = kDefaultTimeoutUs;
  constexpr bool ValidTimeout() const { return timeout_us && timeout_us <= kMaxTimeoutUs; }
};
struct ChunkRepairResult {
  uint64_t verified_bytes = 0, unique_id = 0;
  bool published = false;
};
struct ReplicaDescriptor {
  uint64_t unique_id = 0, length = 0, seal_time = 0;
  ChunkDisposition disposition{};
  ChunkCreateProfile options{};
  uint64_t readable_end = 0, seal_revision = 0;
};
struct ChunkInfo {
  uint64_t id = 0, length = 0, capacity = 0, seal_time = 0, chunk_journal_sn = 0;
  ChunkDisposition disposition{};
  uint32_t recovery_flags = 0;
  bool preallocate = false;
  uint64_t readable_end = 0;
  uint64_t seal_revision = 0, final_size = 0, target_seal_time = 0, unique_id = 0;
  uint32_t damage_reasons = 0, damage_range_count = 0;
  std::array<kytestore_page_range_t, KYTESTORE_MAX_DAMAGE_RANGES> damaged_pages{};
  ChunkFreezeToken freeze{};
  uint32_t Status() const noexcept { return uint32_t(disposition.Summary()); }
};
inline constexpr uint32_t kRecovered = KYTESTORE_RECOVERED;
inline constexpr uint32_t kTailRolledBack = KYTESTORE_TAIL_ROLLED_BACK;
inline constexpr uint32_t kWriteRecoveryRequired = KYTESTORE_WRITE_RECOVERY_REQUIRED;
inline constexpr uint32_t kRecoveryRetryPending = KYTESTORE_RECOVERY_RETRY_PENDING;
enum class RequestOrigin : std::uint8_t { User = 0, Internal = 1, Sdk = User };
using ClientOptions = kytestore::ChunkSdkOptions;
struct ClientStats {
  uint64_t queued = 0, inflight = 0, inflight_bytes = 0, active_channels = 0, peak_channels = 0;
  uint64_t append_rpcs = 0, coalesced_requests = 0;
};
}  // namespace kytestore::client
