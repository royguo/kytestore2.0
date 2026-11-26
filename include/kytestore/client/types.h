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
  uint64_t chunk_id = 0;               // Logical Chunk named by the reply.
  uint64_t observed_eof = UINT64_MAX;  // Actual logical EOF on the responding disk in bytes.
  uint64_t unique_id = 0;              // Disk-local identity of that incarnation.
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
  uint64_t chunk_id = 0;                // Logical Chunk needing repair.
  RepairKind kind = RepairKind::Pages;  // Page repair or whole-instance replacement.
  // Zero-based data pages, excluding header/footer. WholeChunk uses {0,0}.
  uint64_t first_page = 0;  // First zero-based data page for a range repair.
  uint64_t page_count = 0;  // Number of consecutive pages requested.
  static constexpr uint64_t kDefaultTimeoutUs = 300000000, kMaxTimeoutUs = 3600000000ULL;
  uint64_t timeout_us = kDefaultTimeoutUs;  // Repair attempt time budget in microseconds.
  constexpr bool ValidTimeout() const { return timeout_us && timeout_us <= kMaxTimeoutUs; }
};
struct ChunkRepairResult {
  uint64_t verified_bytes = 0;  // Number of bytes checked against repair authority.
  uint64_t unique_id = 0;       // Local incarnation selected by the repair.
  bool published = false;       // Verified result was installed into the live mapping.
};
struct ReplicaDescriptor {
  uint64_t unique_id = 0;          // Disk-local physical incarnation.
  uint64_t length = 0;             // Observed logical EOF in bytes.
  uint64_t seal_time = 0;          // Local seal timestamp.
  ChunkDisposition disposition{};  // Lifecycle phase and health.
  ChunkCreateProfile options{};    // Persisted physical creation profile.
  uint64_t readable_end = 0;       // Exclusive readable prefix in bytes.
  uint64_t seal_revision = 0;      // Revision of the authoritative seal.
};
struct ChunkInfo {
  uint64_t id = 0;                  // Logical Chunk ID.
  uint64_t length = 0;              // Observed logical EOF in bytes.
  uint64_t capacity = 0;            // Configured logical capacity in bytes.
  uint64_t seal_time = 0;           // Local seal timestamp.
  uint64_t chunk_journal_sn = 0;    // Latest local lifecycle journal sequence.
  ChunkDisposition disposition{};   // Independent lifecycle and health values.
  uint32_t recovery_flags = 0;      // Bitmask of recovery observations.
  bool preallocate = false;         // Physical preallocation was requested.
  uint64_t readable_end = 0;        // Exclusive readable prefix in bytes.
  uint64_t seal_revision = 0;       // Decision revision of the target seal.
  uint64_t final_size = 0;          // Target logical EOF in bytes.
  uint64_t target_seal_time = 0;    // Seal timestamp supplied by the authority.
  uint64_t unique_id = 0;           // Local physical incarnation.
  uint32_t damage_reasons = 0;      // Reasons recorded for damage.
  uint32_t damage_range_count = 0;  // Number of populated page ranges.
  std::array<kytestore_page_range_t, KYTESTORE_MAX_DAMAGE_RANGES>
      damaged_pages{};        // Bounded list of damaged physical data-page ranges.
  ChunkFreezeToken freeze{};  // Writer generation and freeze decision applied locally.
  uint32_t Status() const noexcept { return uint32_t(disposition.Summary()); }
};
inline constexpr uint32_t kRecovered = KYTESTORE_RECOVERED;
inline constexpr uint32_t kTailRolledBack = KYTESTORE_TAIL_ROLLED_BACK;
inline constexpr uint32_t kWriteRecoveryRequired = KYTESTORE_WRITE_RECOVERY_REQUIRED;
inline constexpr uint32_t kRecoveryRetryPending = KYTESTORE_RECOVERY_RETRY_PENDING;
enum class RequestOrigin : std::uint8_t { User = 0, Internal = 1, Sdk = User };
using ClientOptions = kytestore::ChunkSdkOptions;
struct ClientStats {
  uint64_t queued = 0;              // Requests waiting for dispatch.
  uint64_t inflight = 0;            // Requests in flight.
  uint64_t inflight_bytes = 0;      // Bytes charged to in-flight requests.
  uint64_t active_channels = 0;     // Transport lanes active now.
  uint64_t peak_channels = 0;       // Peak active lanes.
  uint64_t append_rpcs = 0;         // Physical Append RPCs sent.
  uint64_t coalesced_requests = 0;  // Logical requests combined into another Append RPC.
};
}  // namespace kytestore::client
