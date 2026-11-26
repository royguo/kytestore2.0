#pragma once
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>

#include "kyte/crc32c.h"
#include "kytestore/c/io_limits.h"
#include "kytestore/client/types.h"
namespace kytestore::wire {
inline constexpr uint64_t kMagic = 0x4b59544500000013ULL;
inline constexpr size_t kHardLimit = KYTESTORE_IO_HARD_LIMIT;
inline constexpr size_t kMaxErrorBytes = 4096;
inline constexpr size_t kWorkQuantum = 1U << 20;
using Header = std::array<unsigned char, 80>;
// Append replies use header slot 2 for the byte count of this prefix plus node/disk names.
using AppendFields = std::array<unsigned char, 32>;
enum class AppendSlot : size_t { Chunk = 0, ObservedEof = 1, UniqueId = 2, NodeBytes = 3 };
inline constexpr size_t kMaxAppendPrefix = AppendFields{}.size() + KYTESTORE_NODE_ID_MAX + KYTESTORE_DISK_ID_MAX;
using InstanceFields = std::array<unsigned char, 8>;
enum class InstanceSlot : size_t { UniqueId };
enum class SealMode : uint64_t { FinalizeAtSize, FreezeAtLocalEnd };
using SealFields = std::array<unsigned char, 40>;
enum class SealSlot : size_t { Revision, Time, UniqueId, WriterEpoch, FreezeOperationId };
using RepairFields = std::array<unsigned char, 32>;
using RepairReply = std::array<unsigned char, 24>;
enum class RepairSlot : size_t { Kind, FirstPage, PageCount, TimeoutUs };
enum class RepairReplySlot : size_t { UniqueId, VerifiedBytes, Published };
using ReplicaFields = std::array<unsigned char, 64>;
enum class ReplicaSlot : size_t { UniqueId, Eof, SealTime, Disposition, Capacity, Profile, ReadableEnd, SealRevision };
using InfoFields = std::array<unsigned char, 128 + KYTESTORE_MAX_DAMAGE_RANGES * 16>;
enum class Operation : uint64_t {
  Create = 1,
  Append = 2,
  Read = 3,
  Sync = 4,
  Delete = 5,
  Trim = 6,
  Info = 7,
  MarkReadOnly = 9,
  OpenReplica = 10,
  Repair = 11,
  ReplicaInfo = 12,
  ScheduleInstall = 13,
  Quarantine = 14,
  Seal = 15,
  BindTarget = 16
};
enum class HeaderSlot : size_t {
  Magic = 0,
  OperationOrStatus = 1,
  ChunkId = 2,
  Offset = 3,
  CreatedUid = 3,
  Length = 4,
  Tag = 5,
  Crc = 6,
  UniqueId = 7,
  SealMode = 7,
  ResponseCause = 7,
  TraceId = 8,
  MaxTimeoutMs = 9
};
enum class InfoSlot : size_t {
  Length = 0,
  Capacity = 1,
  Disposition = 2,
  SealTime = 3,
  ChunkJournalSn = 4,
  RecoveryFlags = 5,
  Preallocate = 6,
  ReadableEnd = 7,
  SealRevision,
  FinalSize,
  TargetTime,
  DamageReasons,
  RangeCount,
  UniqueId,
  FirstRange,
  WriterEpoch = FirstRange + 2 * KYTESTORE_MAX_DAMAGE_RANGES,
  FreezeOperationId
};
// Protocol layouts and canonical CRC rules; independent of Photon or sockets.
class FrameCodec {
 public:
  static kytestore_trace_options_t TraceOptions(const Header& h) noexcept {
    const auto id = Decode(h, HeaderSlot::TraceId);
    if (!id) return {};
    const auto word = Decode(h, HeaderSlot::MaxTimeoutMs);
    return {id, word & (kForceLog - 1), word >> 63};
  }
  static constexpr uint64_t kForceLog = uint64_t{1} << 63;
  static void SetTraceOptions(Header& h, kytestore_trace_options_t trace) noexcept {
    Encode(h, HeaderSlot::TraceId, trace.trace_id);
    const auto timeout = std::min(trace.max_timeout_ms, kForceLog - 1);
    Encode(h, HeaderSlot::MaxTimeoutMs, trace.trace_id ? timeout | (trace.force_log ? kForceLog : 0) : 0);
  }
  static Header ResponseHeader(const Header& request) noexcept {
    Header reply{};
    Encode(reply, HeaderSlot::Magic, kMagic);
    Encode(reply, HeaderSlot::Tag, Decode(request, HeaderSlot::Tag));
    const auto id = Decode(request, HeaderSlot::TraceId);
    if (id) {
      Encode(reply, HeaderSlot::TraceId, id);
      Encode(reply, HeaderSlot::MaxTimeoutMs, Decode(request, HeaderSlot::MaxTimeoutMs));
    }
    return reply;
  }
  static constexpr bool RequiresInstance(Operation op) {
    return op == Operation::Delete || op == Operation::Trim || op == Operation::Sync;
  }
  static constexpr uint64_t BodyBytes(Operation op, uint64_t length) {
    if (RequiresInstance(op)) return InstanceFields{}.size();
    return op == Operation::Append || op == Operation::Repair || op == Operation::Seal ? length : 0;
  }
  static constexpr size_t kMaxTargetBytes = 2 + KYTESTORE_NODE_ID_MAX + KYTESTORE_DISK_ID_MAX;
  static std::string EncodeTarget(const ChunkServerTarget& target) {
    std::string body;
    body.reserve(2 + target.node_id.size() + target.disk_id.size());
    body.push_back(static_cast<char>(target.node_id.size()));
    body.push_back(static_cast<char>(target.disk_id.size()));
    body.append(target.node_id).append(target.disk_id);
    return body;
  }
  static bool DecodeTarget(std::string_view body, ChunkServerTarget& target) {
    if (body.size() < 2) return false;
    const size_t node = static_cast<unsigned char>(body[0]), disk = static_cast<unsigned char>(body[1]);
    if (!node || !disk || disk > KYTESTORE_DISK_ID_MAX || body.size() != 2 + node + disk ||
        body.find('\0', 2) != body.npos)
      return false;
    target.node_id = body.substr(2, node);
    target.disk_id = body.substr(2 + node, disk);
    return true;
  }
  static constexpr uint64_t kGroupedAppend = 1ULL << 8;
  template <size_t N, class Slot>
  static void Encode(std::array<unsigned char, N>& h, Slot slot, uint64_t value) {
    for (size_t i = 0; i < 8; ++i)
      h[static_cast<size_t>(slot) * 8 + i] = static_cast<unsigned char>(value >> (56 - i * 8));
  }
  template <size_t N, class Slot>
  static uint64_t Decode(const std::array<unsigned char, N>& h, Slot slot) {
    uint64_t value = 0;
    for (size_t i = 0; i < 8; ++i) value = (value << 8) | h[static_cast<size_t>(slot) * 8 + i];
    return value;
  }
  static uint32_t HeaderCrc(const Header& h) {
    Header canonical = h;
    Encode(canonical, HeaderSlot::Crc, 0);
    return kyte::v2::local::Crc32c({reinterpret_cast<const char*>(canonical.data()), canonical.size()});
  }
  static uint64_t OperationWord(Operation op, client::RequestOrigin source, bool grouped = false) {
    return static_cast<uint64_t>(op) | (static_cast<uint64_t>(source) << 56) | (grouped ? kGroupedAppend : 0);
  }
  static Operation GetOperation(uint64_t word) { return static_cast<Operation>(word & 0xff); }
  static uint64_t GetSource(uint64_t word) { return word >> 56; }
  static constexpr bool IsRepairControl(Operation op) {
    return op == Operation::OpenReplica || op == Operation::ReplicaInfo || op == Operation::Repair ||
           op == Operation::Quarantine || op == Operation::ScheduleInstall;
  }
  static bool ValidOperation(uint64_t word) {
    const auto op = GetOperation(word);
    if (GetSource(word) > 1 || (word & 0x00ffffffffffff00ULL & ~kGroupedAppend) || op < Operation::Create ||
        (op > Operation::Info && op < Operation::MarkReadOnly) || op > Operation::Seal)
      return false;
    return op == Operation::Append || !(word & kGroupedAppend);
  }
  static ReplicaFields EncodeReplica(const client::ReplicaDescriptor& descriptor) {
    ReplicaFields f{};
    Encode(f, ReplicaSlot::UniqueId, descriptor.unique_id);
    Encode(f, ReplicaSlot::Eof, descriptor.length);
    Encode(f, ReplicaSlot::SealTime, descriptor.seal_time);
    Encode(f, ReplicaSlot::Capacity, descriptor.options.capacity);
    Encode(f, ReplicaSlot::Profile, descriptor.options.Flags());
    Encode(f, ReplicaSlot::Disposition, descriptor.disposition.Encode());
    Encode(f, ReplicaSlot::ReadableEnd, descriptor.readable_end);
    Encode(f, ReplicaSlot::SealRevision, descriptor.seal_revision);
    return f;
  }
  static SealFields EncodeSeal(uint64_t uid, uint64_t revision, uint64_t time, ChunkFreezeToken token) {
    SealFields fields{};
    Encode(fields, SealSlot::UniqueId, uid);
    Encode(fields, SealSlot::Revision, revision);
    Encode(fields, SealSlot::Time, time);
    Encode(fields, SealSlot::WriterEpoch, token.writer_epoch);
    Encode(fields, SealSlot::FreezeOperationId, token.freeze_operation_id);
    return fields;
  }
  static bool DecodeReplica(const ReplicaFields& f, client::ReplicaDescriptor& d) {
    client::ReplicaDescriptor decoded = {Decode(f, ReplicaSlot::UniqueId),   Decode(f, ReplicaSlot::Eof),
                                         Decode(f, ReplicaSlot::SealTime),   {},
                                         {Decode(f, ReplicaSlot::Capacity)}, Decode(f, ReplicaSlot::ReadableEnd)};
    if (!decoded.unique_id || !decoded.options.SetFlags(Decode(f, ReplicaSlot::Profile)) ||
        !ValidView(decoded, Decode(f, ReplicaSlot::Disposition)))
      return false;
    decoded.seal_revision = Decode(f, ReplicaSlot::SealRevision);
    d = decoded;
    return true;
  }
  static InfoFields EncodeInfo(const client::ChunkInfo& info) {
    InfoFields fields{};
    Encode(fields, InfoSlot::Length, info.length);
    Encode(fields, InfoSlot::Capacity, info.capacity);
    Encode(fields, InfoSlot::SealTime, info.seal_time);
    Encode(fields, InfoSlot::ChunkJournalSn, info.chunk_journal_sn);
    Encode(fields, InfoSlot::RecoveryFlags, info.recovery_flags);
    Encode(fields, InfoSlot::Preallocate, info.preallocate);
    Encode(fields, InfoSlot::Disposition, info.disposition.Encode());
    Encode(fields, InfoSlot::ReadableEnd, info.readable_end);
    Encode(fields, InfoSlot::SealRevision, info.seal_revision);
    Encode(fields, InfoSlot::FinalSize, info.final_size);
    Encode(fields, InfoSlot::TargetTime, info.target_seal_time);
    Encode(fields, InfoSlot::UniqueId, info.unique_id);
    Encode(fields, InfoSlot::WriterEpoch, info.freeze.writer_epoch);
    Encode(fields, InfoSlot::FreezeOperationId, info.freeze.freeze_operation_id);
    Encode(fields, InfoSlot::DamageReasons, info.damage_reasons);
    Encode(fields, InfoSlot::RangeCount, info.damage_range_count);
    for (size_t i = 0; i < info.damage_range_count; ++i) {
      Encode(fields, size_t(InfoSlot::FirstRange) + 2 * i, info.damaged_pages[i].first);
      Encode(fields, size_t(InfoSlot::FirstRange) + 2 * i + 1, info.damaged_pages[i].count);
    }
    return fields;
  }
  static bool DecodeInfo(const InfoFields& fields, uint64_t id, client::ChunkInfo& info) {
    const auto flags = Decode(fields, InfoSlot::RecoveryFlags);
    constexpr uint64_t known_flags = client::kRecovered | client::kTailRolledBack | client::kWriteRecoveryRequired |
                                     client::kRecoveryRetryPending | KYTESTORE_REPAIR_INSTALLED;
    const auto preallocate = Decode(fields, InfoSlot::Preallocate);
    if ((flags & ~known_flags) || preallocate > 1) return false;
    client::ChunkInfo decoded = {id,
                                 Decode(fields, InfoSlot::Length),
                                 Decode(fields, InfoSlot::Capacity),
                                 Decode(fields, InfoSlot::SealTime),
                                 Decode(fields, InfoSlot::ChunkJournalSn),
                                 {},
                                 static_cast<uint32_t>(flags),
                                 bool(preallocate),
                                 Decode(fields, InfoSlot::ReadableEnd)};
    if (!ValidView(decoded, Decode(fields, InfoSlot::Disposition)) ||
        ((flags & client::kRecoveryRetryPending) && decoded.disposition.health != ReplicaHealth::BrokenReadOnly))
      return false;
    decoded.unique_id = Decode(fields, InfoSlot::UniqueId);
    if (!decoded.unique_id) return false;
    decoded.seal_revision = Decode(fields, InfoSlot::SealRevision);
    decoded.freeze = {Decode(fields, InfoSlot::WriterEpoch), Decode(fields, InfoSlot::FreezeOperationId)};
    if (!decoded.disposition.ValidFreezeOperationIdentity(decoded.freeze, decoded.seal_revision)) return false;
    decoded.final_size = Decode(fields, InfoSlot::FinalSize);
    decoded.target_seal_time = Decode(fields, InfoSlot::TargetTime);
    const auto reasons = Decode(fields, InfoSlot::DamageReasons), ranges = Decode(fields, InfoSlot::RangeCount);
    if ((reasons & ~uint64_t(KYTESTORE_DAMAGE_ALL)) || ranges > KYTESTORE_MAX_DAMAGE_RANGES ||
        (ranges && !(reasons & KYTESTORE_DAMAGE_PAGE_CRC)) ||
        (!decoded.seal_revision && (decoded.final_size || decoded.target_seal_time)))
      return false;
    decoded.damage_reasons = reasons;
    decoded.damage_range_count = ranges;
    uint64_t end = 0;
    for (size_t i = 0; i < ranges; ++i) {
      const auto first = Decode(fields, size_t(InfoSlot::FirstRange) + i * 2),
                 count = Decode(fields, size_t(InfoSlot::FirstRange) + i * 2 + 1);
      if (!count || first > UINT64_MAX - count || (i && first <= end)) return false;
      decoded.damaged_pages[i] = {first, count};
      end = first + count;
    }
    info = decoded;
    return true;
  }

 private:
  template <class View>
  static bool ValidView(View& view, uint64_t axes) {
    if (!view.disposition.Decode(axes)) return false;
    return view.disposition.health == ReplicaHealth::BrokenReadOnly
               ? view.readable_end <= view.length
               : view.readable_end == view.disposition.ReadableEnd(view.length, UINT64_MAX);
  }
};
}  // namespace kytestore::wire
