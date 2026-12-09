#pragma once
#include <string_view>

#include "chunkserver/chunk_types.h"
#include "common/crc32c.h"
#include "common/system_util.h"

namespace kyte::v2::local {
class MetadataEncoding {
 public:
  static void Put(char* p, uint64_t value, size_t bytes = 8) {
    for (size_t i = 0; i < bytes; ++i) p[i] = char(value >> (8 * i));
  }
  static uint64_t Get(const char* p, size_t bytes = 8) {
    uint64_t value = 0;
    for (size_t i = 0; i < bytes; ++i) value |= uint64_t(static_cast<unsigned char>(p[i])) << (8 * i);
    return value;
  }
  static constexpr size_t kControlBytes = 188;
  // A data-page index or page count fits in 56 bits across the entire signed
  // byte address space. Eight compact range pairs leave 16 bytes for the fence
  // identity without increasing the 256-byte chunk meta checkpoint record.
  static constexpr size_t kPageFieldBytes = 7;
  static_assert(uint64_t(INT64_MAX) / kPayloadBytes + 1 < (uint64_t{1} << 56));
  // The range count fits in one byte. The next three store the immutable Create profile
  // (layout and shard ordinal), shared by the operation journal and the 256-byte checkpoint.
  static_assert(DamageInfo::kMaxRanges <= UINT8_MAX);
  static void PutControl(char* p, const ReplicaControl& c, const ChunkCreateProfile& profile, uint8_t policy = 0) {
    Put(p, c.target.revision);
    Put(p + 8, c.target.size);
    Put(p + 16, c.target.time);
    Put(p + 24, c.old_tail_write_seq_sn);
    Put(p + 32, c.old_tail_crc, 4);
    Put(p + 36, unsigned(c.pending_write) | (unsigned(c.verify_old_tail) << 1) | (uint32_t(policy) << 8), 4);
    Put(p + 160, c.freeze.writer_epoch);
    Put(p + 168, c.freeze.freeze_operation_id);
    Put(p + 176, c.pending_end);
    Put(p + 184, c.pending_crc, 4);
    Put(p + 45, profile.Flags() >> 8, 3);
    if (!c.damage) return;
    Put(p + 40, c.damage->reasons, 4);
    Put(p + 44, c.damage->count, 1);
    for (size_t i = 0; i < c.damage->count; ++i) {
      auto* range = p + 48 + 2 * kPageFieldBytes * i;
      Put(range, c.damage->pages[i].first, kPageFieldBytes);
      Put(range + kPageFieldBytes, c.damage->pages[i].count, kPageFieldBytes);
    }
  }
  static bool GetControl(const char* p, ReplicaControl& c, ChunkCreateProfile& profile, uint8_t* policy = nullptr) {
    c = {};
    c.target = {Get(p), Get(p + 8), Get(p + 16)};
    if (!c.target.revision && (c.target.size || c.target.time)) return false;
    auto flags = Get(p + 36, 4);
    if (policy) {
      if (flags > UINT16_MAX) return false;
      *policy = static_cast<uint8_t>(flags >> 8);
      flags &= UINT8_MAX;
    }
    if (flags > 3 || (flags == 2)) return false;
    c.pending_write = flags & 1;
    c.verify_old_tail = flags & 2;
    c.freeze = {Get(p + 160), Get(p + 168)};
    c.pending_end = Get(p + 176);
    c.pending_crc = Get(p + 184, 4);
    if ((!c.pending_write && c.pending_end) || (!c.pending_end && c.pending_crc)) return false;
    c.old_tail_write_seq_sn = Get(p + 24);
    c.old_tail_crc = Get(p + 32, 4);
    if (!c.verify_old_tail && (c.old_tail_write_seq_sn || c.old_tail_crc)) return false;
    DamageInfo damage;
    damage.reasons = Get(p + 40, 4);
    damage.count = Get(p + 44, 1);
    if (!profile.SetFlags((Get(p + 45, 3) << 8) | uint32_t(profile.preallocate))) return false;
    if ((damage.reasons & ~DamageInfo::kReasons) || damage.count > DamageInfo::kMaxRanges ||
        (damage.count && !(damage.reasons & PageChecksum)))
      return false;
    uint64_t end = 0;
    for (size_t i = 0; i < DamageInfo::kMaxRanges; ++i) {
      const auto* range = p + 48 + i * 2 * kPageFieldBytes;
      const uint64_t first = Get(range, kPageFieldBytes), count = Get(range + kPageFieldBytes, kPageFieldBytes);
      if (i >= damage.count) {
        if (first || count) return false;
        continue;
      }
      if (!count || first > uint64_t(INT64_MAX) / kPayloadBytes ||
          count > uint64_t(INT64_MAX) / kPayloadBytes + 1 - first || (i && first <= end))
        return false;
      damage.pages[i] = {first, count};
      end = first + count;
    }
    if (damage.reasons) c.damage = std::make_shared<const DamageInfo>(damage);
    return true;
  }
  static bool ValidStorageId(std::string_view id) { return kytestore::SystemUtil::ValidStorageId(id); }
  static uint32_t UpdateCrc(uint32_t crc, const char* data, size_t size) { return ~ExtendCrc32c(~crc, {data, size}); }
  static uint32_t Policy(const ChunkCreateProfile& options, bool recheck_pending) {
    return uint32_t(options.preallocate) | (recheck_pending ? 2U : 0U);
  }
  static bool ReadPolicy(uint32_t value, ChunkDisposition status, ChunkCreateProfile& options, bool& recheck_pending) {
    const auto target = (value >> 1) & 3;
    if (target > 1 || (target && status != ChunkStatus::BrokenReadOnly)) return false;
    if (value & ~7U) return false;
    options.preallocate = value & 1;
    recheck_pending = target != 0;
    return true;
  }
};
}  // namespace kyte::v2::local
