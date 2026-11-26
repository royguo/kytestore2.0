#pragma once
#include <algorithm>
#include <array>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "kyte/chunk_result.h"
#include "kytestore/chunk_state.h"
#include "kytestore/client/chunk_profile.h"
#include "kytestore/protocol/chunk_pages.h"
#include "kytestore/system_util.h"

// Shared Chunk data model. Storage, journal, recovery and transport use these
// declarations; implementation-private handles remain members of their owner.
namespace kyte::v2::local {
using kytestore::client::ChunkCreateProfile;
using kytestore::protocol::DiscardedPages;
using kytestore::protocol::kHeaderBytes;
using kytestore::protocol::kPageBytes;
using kytestore::protocol::kPageWriteSeqOffset;
using kytestore::protocol::kPayloadBytes;
using Page = std::array<std::byte, kPageBytes>;
// Move-only buffer loan. A backend may supply registered DMA memory. The loan
// must end before closing that backend and must stay on its owner thread.
struct PageBuffer {
  Page* data = nullptr;
  std::size_t count = 0;
  void* owner = nullptr;
  void (*release)(void*, Page*) noexcept = nullptr;
  PageBuffer() = default;
  PageBuffer(Page* p, std::size_t n, void* o, void (*f)(void*, Page*) noexcept)
      : data(p), count(n), owner(o), release(f) {}
  ~PageBuffer() { Reset(); }
  PageBuffer(const PageBuffer&) = delete;
  PageBuffer& operator=(const PageBuffer&) = delete;
  PageBuffer(PageBuffer&& other) noexcept { *this = std::move(other); }
  PageBuffer& operator=(PageBuffer&& other) noexcept {
    if (this != &other) {
      Reset();
      data = std::exchange(other.data, nullptr);
      count = std::exchange(other.count, 0);
      owner = other.owner;
      release = other.release;
    }
    return *this;
  }
  void Reset() noexcept {
    if (data) release(owner, std::exchange(data, nullptr));
    count = 0;
  }
  std::span<Page> pages() { return {data, count}; }
};

// One request owns all physical pages until storage/network completion. Payload
// views omit headers and unrequested bytes. Loans stay on their ChunkFS owner.
struct ChunkBuffer {
  std::vector<PageBuffer> blocks;
  std::shared_ptr<const Page> read_tail;
  uint64_t offset = 0;
  size_t length = 0, page_count = 0, block_pages = 0;
  ChunkBuffer() = default;
  ChunkBuffer(const ChunkBuffer&) = delete;
  ChunkBuffer& operator=(const ChunkBuffer&) = delete;
  ChunkBuffer(ChunkBuffer&& other) noexcept { *this = std::move(other); }
  ChunkBuffer& operator=(ChunkBuffer&& other) noexcept {
    if (this != &other) {
      blocks = std::move(other.blocks);
      read_tail = std::move(other.read_tail);
      offset = std::exchange(other.offset, 0);
      length = std::exchange(other.length, 0);
      page_count = std::exchange(other.page_count, 0);
      block_pages = std::exchange(other.block_pages, 0);
    }
    return *this;
  }
  static constexpr size_t Pages(uint64_t offset, size_t length) noexcept {
    return length ? (offset % kPayloadBytes + length + kPayloadBytes - 1) / kPayloadBytes : 0;
  }
  static constexpr size_t Blocks(size_t pages, size_t pages_per_block) noexcept {
    return pages / pages_per_block + (pages % pages_per_block != 0);
  }
  void Reset() noexcept {
    read_tail.reset();
    blocks.clear();
    offset = 0;
    length = page_count = block_pages = 0;
  }
  Page& MutableAt(size_t index) noexcept { return blocks[index / block_pages].data[index % block_pages]; }
  const Page& At(size_t index) const noexcept {
    if (read_tail && index + 1 == page_count) return *read_tail;
    return blocks[index / block_pages].data[index % block_pages];
  }
  std::string_view Payload(size_t index) const noexcept {
    const size_t prefix = offset % kPayloadBytes;
    const size_t start = index == 0 ? prefix : 0;
    const size_t consumed = index == 0 ? 0 : index * kPayloadBytes - prefix;
    const size_t bytes = std::min(kPayloadBytes - start, length - consumed);
    return {reinterpret_cast<const char*>(At(index).data()) + kHeaderBytes + start, bytes};
  }
};

using kytestore::ChunkDisposition;
using kytestore::ChunkPhase;
using kytestore::ChunkStatus;
using kytestore::ReplicaHealth;
inline constexpr std::array<const char*, KYTESTORE_CHUNK_STATE_COUNT> kChunkStatusNames{
    "writable", "sealed", "broken_readonly", "logical_deleted", "broken_not_available", "frozen"};
using kytestore::ChunkFreezeToken;
constexpr bool IsBroken(ChunkStatus status) {
  return status == ChunkStatus::BrokenReadOnly || status == ChunkStatus::BrokenNotAvailable;
}
// The original object uses generation zero. Replacements have a separate physical
// namespace, so every uint64_t remains available to the logical Chunk ID allocator.
struct ChunkObjectKey {
  uint64_t id;
  uint64_t generation;
  constexpr ChunkObjectKey(uint64_t id = 0, uint64_t generation = 0) : id(id), generation(generation) {}
  constexpr auto operator<=>(const ChunkObjectKey&) const = default;
};
struct SealTarget {
  uint64_t revision = 0, size = 0, time = 0;
  bool operator==(const SealTarget&) const = default;
};
enum DamageReason : uint32_t {
  PageChecksum = KYTESTORE_DAMAGE_PAGE_CRC,
  SequenceRegression = KYTESTORE_DAMAGE_SEQUENCE,
  InvalidFooter = KYTESTORE_DAMAGE_FOOTER,
  MissingSuffix = KYTESTORE_DAMAGE_MISSING_SUFFIX,
  StorageFailure = KYTESTORE_DAMAGE_STORAGE,
  ReplicaExcluded = KYTESTORE_DAMAGE_EXCLUDED,
  UnknownRange = KYTESTORE_DAMAGE_UNKNOWN_RANGE
};
struct DamageInfo {
  struct Range {
    uint64_t first = 0, count = 0;
    bool operator==(const Range&) const = default;
  };
  static constexpr size_t kMaxRanges = KYTESTORE_MAX_DAMAGE_RANGES;
  static constexpr uint32_t kReasons = KYTESTORE_DAMAGE_ALL;
  uint32_t reasons = 0, count = 0;
  std::array<Range, kMaxRanges> pages{};
  bool operator==(const DamageInfo&) const = default;
  // Apply to a private copy before IO. Persist the remainder only after verified repair.
  Result RemovePages(Range repaired) {
    for (size_t i = 0; i < count; ++i) {
      const Range old = pages[i];
      if (repaired.first < old.first) break;
      const auto left = repaired.first - old.first;
      if (left >= old.count) continue;
      if (!repaired.count || repaired.count > old.count - left) break;
      const auto right = old.count - left - repaired.count;
      if (left && right && count == kMaxRanges)
        return {Code::kMetadataLimitExceeded, "repair would split a full damage list; repair the range from an edge"};
      if (left && right) {
        std::move_backward(pages.begin() + i + 1, pages.begin() + count, pages.begin() + count + 1);
        ++count;
        pages[i + 1] = {repaired.first + repaired.count, right};
      }
      if (left)
        pages[i].count = left;
      else if (right)
        pages[i] = {repaired.first + repaired.count, right};
      else {
        std::move(pages.begin() + i + 1, pages.begin() + count, pages.begin() + i);
        pages[--count] = {};
      }
      return {};
    }
    return {Code::kConflict, "requested pages are outside recorded checksum damage"};
  }
  void AddPage(uint64_t page) {
    if (reasons & UnknownRange) return;
    size_t i = 0;
    while (i < count && pages[i].first + pages[i].count < page) ++i;
    if (i < count && pages[i].first <= page + 1) {
      const auto end = std::max(page + 1, pages[i].first + pages[i].count);
      pages[i].first = std::min(page, pages[i].first);
      pages[i].count = end - pages[i].first;
      if (i + 1 < count && end == pages[i + 1].first) {
        pages[i].count += pages[i + 1].count;
        std::move(pages.begin() + i + 2, pages.begin() + count, pages.begin() + i + 1);
        pages[--count] = {};
      }
    } else if (count < kMaxRanges) {
      std::move_backward(pages.begin() + i, pages.begin() + count, pages.begin() + count + 1);
      pages[i] = {page, 1};
      ++count;
    } else {
      reasons |= UnknownRange;
      pages = {};
      count = 0;
    }
  }
};
// Copied with directory snapshots. Only damaged replicas allocate the range list.
struct ReplicaControl {
  SealTarget target{};
  ChunkFreezeToken freeze{};
  std::shared_ptr<const DamageInfo> damage;
  uint64_t old_tail_write_seq_sn = 0;
  uint32_t old_tail_crc = 0;
  uint64_t pending_end = 0;
  uint32_t pending_crc = 0;
  void ClearPendingWrite() noexcept {
    pending_write = verify_old_tail = false;
    old_tail_write_seq_sn = pending_end = 0;
    old_tail_crc = pending_crc = 0;
  }
  bool pending_write = false, verify_old_tail = false;
  bool RecordDamage(uint32_t reason, uint64_t page = UINT64_MAX) {
    DamageInfo next = damage ? *damage : DamageInfo{};
    next.reasons |= reason;
    if (page != UINT64_MAX) next.AddPage(page);
    if (damage && next == *damage) return false;
    damage = std::make_shared<const DamageInfo>(next);
    return true;
  }
  bool operator==(const ReplicaControl& r) const {
    return freeze == r.freeze && target == r.target && pending_end == r.pending_end && pending_crc == r.pending_crc &&
           pending_write == r.pending_write && verify_old_tail == r.verify_old_tail && old_tail_crc == r.old_tail_crc &&
           old_tail_write_seq_sn == r.old_tail_write_seq_sn &&
           (damage == r.damage || (damage && r.damage && *damage == *r.damage));
  }
};
struct ChunkState : ReplicaControl {
  ChunkState(uint64_t bytes = 0, ChunkDisposition disposition = ChunkStatus::Writable, uint64_t sealed_at = 0,
             uint64_t sequence = 0, uint32_t flags = 0)
      : length(bytes), status(disposition), seal_time(sealed_at), chunk_journal_sn(sequence), recovery_flags(flags) {}
  std::uint64_t length = 0;
  ChunkDisposition status{};
  bool replacement = false;
  uint64_t read_limit = UINT64_MAX;  // First untrusted byte of a sequence-inverted suffix.
  uint64_t ReadableEnd() const noexcept { return status.ReadableEnd(length, read_limit); }
  kytestore::client::ReplicaDescriptor Descriptor() const noexcept {
    return {unique_id, length, seal_time, status, options, ReadableEnd(), target.revision};
  }
  void LimitReads(uint64_t bound) noexcept {
    if (status.health == ReplicaHealth::BrokenReadOnly && bound != UINT64_MAX)
      read_limit = std::min({read_limit, length, bound});
  }
  ChunkObjectKey Object(uint64_t id) const noexcept { return {id, replacement ? unique_id : 0}; }
  bool verify_read_identity = false;  // Last recovery inspection ended in a device error.
  std::uint64_t seal_time = 0;
  std::uint64_t chunk_journal_sn = 0;
  std::uint64_t unique_id = 0;       // Immutable identity of this physical creation.
  std::uint32_t recovery_flags = 0;  // Current-startup observations, not an ACK history.
  // Durable retry intent. The phase determines the target when IO is retried.
  bool recheck_pending = false;
  // Preserve the journaled isolation policy while a startup transition awaits persistence.
  struct RecoverySource {
    ChunkDisposition status;
    bool recheck_pending;
    uint64_t read_limit;
    ReplicaControl control;
  };
  std::optional<RecoverySource> recovered_from{};
  ChunkCreateProfile options{};
  bool NeedsSeal() const {
    return target.revision && (status == ChunkStatus::Writable || status == ChunkStatus::Frozen);
  }
  bool NeedsLocalRecheck() const { return recheck_pending || NeedsSeal(); }
  bool NeedsReclaim() const { return status == ChunkStatus::LogicalDeleted; }
  bool NeedsWriteRecovery() const {
    return pending_write || (recovery_flags & kytestore::client::kWriteRecoveryRequired);
  }
  static constexpr bool ValidRecheck(ChunkDisposition disposition, bool pending) {
    return !pending || disposition.health == ReplicaHealth::BrokenReadOnly;
  }

  bool WasSealed() const noexcept { return status.phase == ChunkPhase::Sealed; }
  bool ReadyForRepair() const noexcept { return IsBroken(status) && (WasSealed() || target.revision != 0); }
  bool CanReplaceWith(const SealTarget& version) const noexcept {
    return ReadyForRepair() && version.revision && (!target.revision || target == version);
  }
  bool CanRestoreAs(ChunkStatus next) const noexcept {
    return next == status.HealthyStatus() || (next == ChunkStatus::Sealed && status.phase == ChunkPhase::Unsealed);
  }
  void SetStatus(ChunkStatus next) noexcept {
    status.Set(next);
    if (status.health != ReplicaHealth::BrokenReadOnly) read_limit = UINT64_MAX;
  }
  void ObserveTransition(ChunkStatus next) {
    if (!recovered_from) recovered_from = RecoverySource{status, recheck_pending, read_limit, *this};
    SetStatus(next);
  }
  ChunkState JournaledState() const {
    ChunkState saved = *this;
    if (recovered_from) {
      static_cast<ReplicaControl&>(saved) = recovered_from->control;
      saved.status = recovered_from->status;
      saved.recheck_pending = recovered_from->recheck_pending;
      saved.read_limit = recovered_from->read_limit;
      if (saved.status == ChunkStatus::Writable) saved.seal_time = 0;
    }
    return saved;
  }
};
// Live allocation geometry. Unallocated thin extents consume no units.
struct DiskAllocationSpace {
  uint64_t total_units = 0, free_units = 0, unit_bytes = 0;
  bool AllowsGrowth(unsigned rate, uint64_t growth, uint64_t reserved = 0) const {
    if (!unit_bytes) return true;
    if (free_units > total_units) return false;
    using Wide = unsigned __int128;
    const Wide used = total_units - free_units, limit = Wide(total_units) * rate;
    return used * 100 < limit && (used + growth + reserved) * 100 <= limit;
  }
  uint64_t UnitsFor(uint64_t bytes) const { return bytes / unit_bytes + (bytes % unit_bytes != 0); }
};
struct DiskSpaceUsage {
  uint64_t logical_used_bytes = 0, logical_capacity_bytes = 0;
  std::optional<uint64_t> physical_used_bytes;
};

// Keep enough precision to subtract an individual chunk even after a gauge saturates.
class LogicalSpaceTotals {
 public:
  void Add(const ChunkState& state) {
    if (!state.NeedsReclaim()) {
      used_ += state.length;
      capacity_ += state.options.capacity;
    }
  }
  void Remove(const ChunkState& state) {
    if (!state.NeedsReclaim()) {
      used_ -= state.length;
      capacity_ -= state.options.capacity;
    }
  }
  DiskSpaceUsage Usage(std::optional<uint64_t> physical = {}) const {
    return {static_cast<uint64_t>(std::min<unsigned __int128>(used_, UINT64_MAX)),
            static_cast<uint64_t>(std::min<unsigned __int128>(capacity_, UINT64_MAX)), physical};
  }

 private:
  unsigned __int128 used_ = 0, capacity_ = 0;
};
struct KVRecord {
  std::uint64_t id = 0;
  ChunkState state;
  std::uint64_t version = 0;
};
enum class RepairTraffic : size_t { Scrub, Receive, Serve, Send, Write, Verify, Count };
struct RepairTrafficStats {
  static constexpr std::array<const char*, size_t(RepairTraffic::Count)> kNames = {"scrub", "receive", "serve",
                                                                                   "send",  "write",   "verify"};
  std::array<uint64_t, kNames.size()> bytes{};
  uint64_t wait_us = 0;
};
struct ScrubStats {
  uint64_t passes = 0, inspected = 0, pages = 0, discarded = 0, defects = 0, deferred = 0;
  uint64_t repair_attempts = 0, repair_completed = 0, repair_failures = 0;
};
struct RecoveryWorkStats {
  ScrubStats scrub;
  RepairTrafficStats traffic;
  struct Work {
    uint64_t attempts = 0, successes = 0, failures = 0;
  };
  Work repair, reclaim;
  struct ReplicaWork {
    uint64_t attempts = 0, completed = 0, verified_bytes = 0, duration_us = 0;
    uint64_t retries = 0, source_reselections = 0;
  };
  std::array<ReplicaWork, kytestore::client::kRepairNames.size()> replicas{};
  uint64_t retry_scan_max_us = 0;
};
struct BlobAuditStats {
  uint64_t passes = 0, locators = 0, records = 0, orphans = 0, missing = 0, duplicates = 0, invalid = 0, skipped = 0,
           max_batch_us = 0;
};
struct JournalMaintenanceStats {
  uint64_t generation = 0, base_chunk_journal_sn = 0, chunk_meta_checkpoint_bytes = 0,
           chunk_meta_checkpoint_records = 0, periodic = 0, forced = 0, noops = 0;
  uint64_t barrier_wait_us = 0, barrier_hold_us = 0, snapshot_us = 0, rotate_us = 0;
  uint64_t overlapping_appends = 0, rotations = 0;
  uint64_t retention_pending = 0, retention_failures = 0, removed_files = 0, removed_bytes = 0;
};
enum class ChunkInspection { Recover, Scrub };
// Owner-fiber progress for one physical inspection, never persisted.
struct RecoveryProgress {
  uint64_t last_io_us = 0, verified_end = 0;
  const char* stage = "open";
  bool header_verified = false, detached = false;
};
struct RecoveryStats {
  RecoveryProgress* progress = nullptr;
  bool BeginIo(const char* stage) {
    if (!progress) return true;
    if (progress->detached) return false;
    progress->stage = stage;
    progress->last_io_us = kytestore::SystemUtil::MonotonicMicros();
    return true;
  }
  void AddInspection(const RecoveryStats& s) {
    pages += s.pages;
    observed_bytes += s.observed_bytes;
    damaged_files += s.damaged_files;
    missing_files += s.missing_files;
    empty_fast_paths += s.empty_fast_paths;
    rolled_back_chunks += s.rolled_back_chunks;
    recovered_seals += s.recovered_seals;
  }
  uint64_t empty_fast_paths = 0, peak_concurrency = 0, scan_us = 0;
  uint64_t files = 0, pages = 0, observed_bytes = 0, damaged_files = 0, missing_files = 0;
  uint64_t rolled_back_chunks = 0, recovered_seals = 0;
  uint64_t io_retries = 0, deferred_chunks = 0;
};
struct RpcAdmissionStats {
  uint64_t sdk_requests = 0;
  uint64_t large_io_requests = 0;
  uint64_t rpc_crc_failures = 0;
  uint64_t internal_requests = 0;
  uint64_t successful = 0;
  uint64_t business_errors = 0;
  uint64_t service_errors = 0;
  uint64_t transport_errors = 0;
  uint64_t connection_rejections = 0;
};
// In-memory physical locator; only MappingFormat records are serialized.
class SpdkBlobOperation;
struct SpdkBlobLocator {
  uint64_t blob_id = UINT64_MAX;
  uint64_t clusters = 0;
  SpdkBlobOperation* operation = nullptr;  // Borrowed from the active owner's coroutine stack.
  uint64_t unique_id = 0;
  bool duplicate = false, invalid_geometry = false;
  bool Usable() const { return blob_id != UINT64_MAX && !duplicate && !invalid_geometry; }
  bool delete_needs_flush = false;
  bool thin = false;
};
struct SpdkIoStats {
  uint64_t submissions = 0, pages = 0, polls = 0, idle_sleeps = 0, wakeups = 0;
  uint64_t dma_allocations = 0, dma_acquisitions = 0, dma_waits = 0, dma_peak = 0;
};
struct JournalSegment {
  uint64_t base_chunk_journal_sn = 0, last_chunk_journal_sn = 0;
};
struct ChunkMetaCheckpointRef {
  uint64_t cutoff = 0, generation = 0;
};
struct ChunkMetaCheckpointHead {
  ChunkMetaCheckpointRef current, previous;
};
struct JournalAnchor {
  std::uint64_t base_chunk_journal_sn = 0, chunk_meta_checkpoint_generation = 0, last_chunk_journal_sn = 0;
};
struct ChunkMetaCheckpointInfo {
  uint64_t generation = 0, lifecycle_chunk_journal_sn = 0, records = 0;
  DiskSpaceUsage space{};
};
struct JournalRecord {
  std::uint64_t chunk_journal_sn = 0;
  std::uint64_t id = 0;
  std::uint64_t length = 0;
  std::uint64_t seal_time = 0;
  ChunkDisposition status{};
  ChunkCreateProfile options{};
  bool recheck_pending = false;
  uint64_t logical_delete_sn = 0;  // A physical_deleted record references its logical_deleted journal SN.
  uint64_t unique_id = 0;
  uint64_t replaces_unique_id = 0;  // Set only at the atomic replacement commit.
  uint64_t read_limit = UINT64_MAX;
  bool install = false;
  ReplicaControl control{};
  bool ValidReplacement() const noexcept {
    if (!status.ValidBound(length, read_limit) ||
        !status.ValidFreezeOperationIdentity(control.freeze, control.target.revision))
      return false;
    if (!install && !replaces_unique_id) return true;
    return status == ChunkStatus::Sealed && control.target.revision && control.target.size == length &&
           control.target.time == seal_time && unique_id && unique_id != replaces_unique_id && control.freeze.Empty() &&
           !(install && replaces_unique_id) && !logical_delete_sn && !recheck_pending;
  }
};
}  // namespace kyte::v2::local
