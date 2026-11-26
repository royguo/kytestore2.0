#pragma once
#include <array>
#include <cstdint>
#include <optional>
#include <variant>
#include <vector>

#include "kytestore/blob_types.h"
#include "kytestore/chunk_options.h"
#include "kytestore/client/control_hint.h"
#include "kytestore/protocol/chunk_pages.h"
#include "kytestore/sdk_status.h"

namespace kyte::meta {
using kytestore::BlobId;
using kytestore::ReplicaType;
using kytestore::Status;
using kytestore::protocol::DiscardedPages;

struct Call {
  uint64_t namespace_id = 0;  // Obtained from RootServer discovery and required on every MS call.
  uint64_t timeout_us = 0;    // Remaining budget for this attempt. Zero is expired.
  uint64_t trace_id = 0;
  control::ReplyHint* reply_hint = nullptr;  // Optional evidence for the current control RPC only.
};

struct OperationId {
  // The all-zero value is invalid. The SDK generates one ID per control mutation.
  uint64_t high = 0, low = 0;
  bool operator==(const OperationId&) const = default;
};

// Retries retain the operation ID and arguments, even when the destination MS changes.
struct Mutation {
  Call call;
  OperationId operation_id;
};

struct SessionLease {
  uint64_t namespace_id = 0, session_id = 0, accepted_renew_sn = 0, remaining_lease_us = 0;
};

struct Writer {
  BlobId blob{};
  uint64_t session_id = 0, epoch = 0;
};

struct ChunkKey {
  uint64_t chunk_id = 0, index = 0, placement_revision = 0;
  bool operator==(const ChunkKey&) const = default;
};

enum class UnitRole : uint8_t { Replica, Data, Parity, Redo };
using Digest = std::array<uint8_t, 32>;
struct ReplicaSlot {
  uint16_t slot = 0;
  kytestore::ChunkServerTarget target;
  uint64_t unique_id = 0;  // Unbound until this disk confirms its local instance.
  UnitRole role = UnitRole::Replica;
  uint16_t ordinal = 0;
  uint64_t unit_chunk_id = 0;
  kytestore::ChunkServerEndpoint endpoint;  // Placement-time routing hint, guarded by the disk handshake.
};

// These fields are available in both a compact reader map and a writer plan.
struct ChunkCheckHint {
  BlobId blob{};
  uint64_t group_id = 0;
  uint16_t slot = 0;
  kytestore::ChunkServerTarget target;
  uint64_t unit_id = 0, unique_id = 0;
};

struct ChunkPlan {
  ChunkKey key;
  uint64_t writer_epoch = 0, blob_start = 0, capacity_bytes = 0;
  ReplicaType replica_type = ReplicaType::Replica;
  std::vector<ReplicaSlot> replicas;
  uint32_t packet_bytes = 0, layout_version = 0;
  uint64_t unit_capacity_bytes = 0, redo_capacity_bytes = 0;
  kytestore::EcLayout ec{};
  uint16_t replica_count = 0;
};

// Physical ends are unit-relative. protected_length and parity_prefix are
// group-relative user bytes. A redo offset is never a Blob EOF.
struct UnitReceipt {
  ChunkKey group;
  ReplicaSlot unit;
  uint64_t writer_epoch = 0, version = 0, valid_end = 0;
  Digest tail_digest{};
  bool durable = false;
};
struct UawProgress {
  uint64_t version = 0, protected_length = 0, parity_prefix = 0;
  Digest tail_digest{};
  std::vector<UnitReceipt> units;
  uint64_t redo_window_start = 0;
};

struct TrimDecision {
  uint64_t revision = 0;
  std::vector<DiscardedPages> ranges;  // Complete, ordered, disjoint logical page ranges.
};

struct SealedChunk {
  ChunkPlan plan;
  uint64_t mapped_length = 0;  // Visible bytes from blob_start after any tail truncation.
  uint64_t seal_length = 0, seal_revision = 0, seal_time = 0;
  TrimDecision trim;
  std::optional<UawProgress> uaw;
  // The stored mask records EOF coverage. Published views also apply health and MS isolation.
  uint64_t eligible_slots = UINT64_MAX;
};

struct OpenTail {
  ChunkPlan plan;
  uint64_t checkin_length = 0;  // Chunk-relative lower bound for this writer generation.
  std::optional<UawProgress> uaw;
  uint64_t eligible_slots = UINT64_MAX;
};

struct BlobState {
  BlobId blob{};
  uint64_t capacity_bytes = 0, first_valid_offset = 0, sealed_prefix_end = 0, map_version = 0;
  ReplicaType replica_type = ReplicaType::Replica;
  uint32_t link_count = 0;
  std::optional<OpenTail> open_tail;
  // Capacity limits retained bytes. Absolute positions survive front truncation.
  constexpr uint64_t CapacityEnd() const noexcept {
    return first_valid_offset > UINT64_MAX - capacity_bytes ? UINT64_MAX : first_valid_offset + capacity_bytes;
  }
  uint64_t synced_end = 0;
  kytestore::EcLayout ec{};
  uint16_t replica_count = 0;
};

struct MapCursor {
  BlobId blob{};
  uint64_t map_version = 0, next_offset = 0;
};

struct ChunkRange {
  uint64_t offset = 0, length = 0, min_map_version = 0;
  std::optional<MapCursor> cursor;
};

struct ReadView {
  BlobState state;
  std::vector<SealedChunk> chunks;
  std::optional<MapCursor> next;
};

// A read handle keeps the visible ranges and physical routes. Writer proofs and
// maintenance records stay on MS. Every group in a Blob has the same slot ordering.
struct ReadMapInfo {
  static constexpr unsigned kMaxSlots = KYTESTORE_BLOB_MAX_GROUP_UNITS;
  static_assert(kMaxSlots <= 64, "eligible_slots has one bit per physical unit");
  BlobId blob{};
  uint64_t capacity = 0, first = 0, eof = 0, map_version = 0;
  ReplicaType replica_type{};
  kytestore::EcLayout ec{};
  uint16_t replica_count = 0;
  unsigned Slots() const noexcept;
};
struct ReadTarget {
  kytestore::ChunkServerTarget target;
  kytestore::ChunkServerEndpoint endpoint;
};
// Only groups with an unfinished stripe carry a tail proof in the compact read map.
struct ReadTail {
  uint16_t group_index = 0;
  uint64_t placement = 0, epoch = 0, version = 0, parity_prefix = 0, protected_end = 0;
  uint64_t redo_start = 0, redo_end = 0;
  Digest digest{};
  bool operator==(const ReadTail&) const = default;
  static ReadTail From(uint16_t index, const ChunkPlan& plan, const UawProgress& proof) {
    return {index,
            plan.key.placement_revision,
            plan.writer_epoch,
            proof.version,
            proof.parity_prefix,
            proof.protected_length,
            proof.redo_window_start,
            proof.units.back().valid_end,
            proof.tail_digest};
  }
};
struct ReadGroup {
  uint64_t start = 0, group_id = 0, eligible_slots = UINT64_MAX;
};
struct ReadMapBlock {
  // A block can name at most 128 * 64 distinct disks, even on a large cluster.
  static constexpr size_t kMaxGroups = 128;
  std::vector<ReadGroup> groups;
  std::vector<ReadTarget> targets;
  // Parallel arrays avoid alignment padding. The slot is implicit in the array position.
  std::vector<uint64_t> chunk_ids, unique_ids;
  std::vector<ReadTail> tails;
  std::vector<uint16_t> target_indices;
};
struct ReadSlice {
  const kytestore::ChunkServerTarget* target = nullptr;
  const kytestore::ChunkServerEndpoint* endpoint = nullptr;
  uint64_t chunk_id = 0, offset = 0, length = 0;
  uint64_t group_start = 0, group_end = 0, group_id = 0, eligible_slots = UINT64_MAX;
  size_t slot = 0, base = 0;
  const ReadMapBlock* block = nullptr;
  const ChunkPlan* plan = nullptr;
  std::optional<ReadTail> tail;
  struct Unit {
    const kytestore::ChunkServerTarget& target;
    const kytestore::ChunkServerEndpoint& endpoint;
    uint64_t id, uid;
  };
  Unit Source(size_t index) const {
    if (plan) {
      const auto& unit = plan->replicas[index];
      return {unit.target, unit.endpoint, unit.unit_chunk_id, unit.unique_id};
    }
    const auto& route = block->targets[block->target_indices[base + index]];
    return {route.target, route.endpoint, block->chunk_ids[base + index], block->unique_ids[base + index]};
  }
  size_t Position(kytestore::EcLayout, uint64_t group_offset, uint64_t available) noexcept;
};
struct BlobReadMap {
  ReadMapInfo info;
  std::vector<ReadMapBlock> blocks;
  bool Valid(BlobId expected) const noexcept;
  ReadSlice Locate(uint64_t offset, uint64_t length) const;
};

struct PreparedChunk {
  ChunkPlan plan;  // Only grants creation and staging. Commit assigns the visible start.
  std::optional<ChunkKey> predecessor;
  uint64_t creation_tag = 0;  // Persisted before dispatch. Only private units use it.
};
struct WriteView {
  Writer owner;
  uint64_t append_offset = 0;
  ReadView view;  // Previously published extents. Only Commit activates a prepared group.
  std::optional<PreparedChunk> candidate;
};

struct SlotReceipt {
  kytestore_append_info_t append{};  // CS identity, local UID, expected/assigned offsets and length.
  uint64_t writer_epoch = 0, placement_revision = 0, request_sn = 0;
  uint16_t slot = 0;
};

struct TailProgress {
  ChunkKey key;
  uint64_t confirmed_length = 0;
  std::vector<SlotReceipt> receipts;  // One matching terminal receipt per required slot.
  std::optional<UawProgress> uaw;
};

struct WriterPosition {
  Writer owner;
  uint64_t map_version = 0, sealed_prefix_end = 0;
};

struct WriterProgress {
  WriterPosition position;
  std::optional<TailProgress> tail;  // Present while a group is active on this writer.
  bool outcome_unknown = false;      // Some issued bytes have no definitive completion.
};

struct AdoptedEnd {
  uint64_t adopted_end = 0, map_version = 0;
};
struct PrepareChunkRequest {
  WriterPosition position;
  std::optional<ChunkKey> predecessor, replace_candidate;
  uint64_t failed_create_slots = 0;  // Placement preference confined to this private candidate.
};
struct CommitChunkRequest {
  WriterProgress writer;
  ChunkKey candidate;
  std::optional<ChunkKey> predecessor;
  // Empty group bindings are ordered exactly like the candidate slots. UAW also supports staging a protected suffix.
  std::variant<std::vector<uint64_t>, UawProgress> staged;
  bool keep_sealed_tail = false;  // Retain the protected suffix in its original sealed mapping.
};
struct CommittedChunk {
  ChunkPlan active;
  uint64_t old_adopted_end = 0, append_offset = 0, map_version = 0;
};
struct DurableEnd {
  uint64_t synced_end = 0, map_version = 0;
};
struct RetainedStart {
  uint64_t first_valid_offset = 0, map_version = 0;
};

// An OK internal RPC can report that the durable operation is still running.
// Only a completed decision can satisfy the corresponding public SDK call.
struct Pending {
  uint64_t retry_after_us = 0;
};
template <class T>
using Decision = std::variant<Pending, T>;

enum class MutationMethod {
  Unknown,
  CreateSession,
  CloseSession,
  CreateBlob,
  HardLinkBlob,
  RenameBlob,
  UnlinkBlob,
  DeleteBlob,
  OpenWrite,
  SyncWriter,
  CloseWriter,
  TruncateBlob,
  FTruncateBlob,
  RecordChunkTrim,
  PrepareChunk,
  CommitChunk
};

struct OperationQuery {
  OperationId operation_id;
  MutationMethod method = MutationMethod::Unknown;
  std::optional<BlobId> blob;                  // Absent for cluster-scoped decisions, including CreateBlob.
  std::array<uint8_t, 32> arguments_digest{};  // Same canonical business arguments as the original mutation.
};

struct CompletedOperation {
  Status status;  // The original business status, even when QueryOperation itself succeeds.
  std::variant<std::monostate, BlobId, SessionLease, WriteView, AdoptedEnd, DurableEnd, RetainedStart, TrimDecision,
               PreparedChunk, CommittedChunk>
      value;
};
using OperationValue = decltype(CompletedOperation::value);
struct OperationNotRecorded {};
using OperationState = std::variant<OperationNotRecorded, Pending, CompletedOperation>;
}  // namespace kyte::meta
