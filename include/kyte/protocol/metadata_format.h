#pragma once
#include <algorithm>
#include <cstring>
#include <string_view>

#include "kyte/protocol/chunk_format.h"
#include "kyte/protocol/metadata_encoding.h"
#include "kytestore/system_util.h"

namespace kyte::v2::local {
// One CRC-protected record in disk.conf and in the spdk blobstore super blob.
class DiskIdentityFormat {
 public:
  static constexpr char kName[] = "disk.conf", kTemporary[] = "disk.conf.tmp";
  static constexpr std::string_view kPrefix = "KYTE-DISK-2\n";
  static constexpr size_t kRecordBytes = kPrefix.size() + 32 + 32 + 8 + 4;
  using Record = std::array<char, kRecordBytes>;
  static void Encode(char* data, std::string_view disk, std::string_view node, uint64_t upper) {
    char* p = std::copy(kPrefix.begin(), kPrefix.end(), data);
    p = std::copy_n(disk.data(), 32, p);
    p = std::copy_n(node.data(), 32, p);
    MetadataEncoding::Put(p, upper);
    MetadataEncoding::Put(p + 8, Crc32c({data, kRecordBytes - 4}), 4);
  }
  static bool Decode(std::string_view record, std::string& disk, std::string& node, uint64_t& upper) {
    if (record.size() != kRecordBytes || !record.starts_with(kPrefix) ||
        MetadataEncoding::Get(record.data() + kRecordBytes - 4, 4) != Crc32c(record.substr(0, kRecordBytes - 4)))
      return false;
    const auto d = record.substr(kPrefix.size(), 32), n = record.substr(kPrefix.size() + 32, 32);
    if (!MetadataEncoding::ValidStorageId(d) || !MetadataEncoding::ValidStorageId(n)) return false;
    disk = d;
    node = n;
    upper = MetadataEncoding::Get(record.data() + kRecordBytes - 12);
    return true;
  }
};
class JournalFormat {
 public:
  static constexpr size_t kBlockBytes = 4096;
  static constexpr uint64_t kVersion = 18;
  static constexpr std::string_view kMagic = "KYTEOP18";
  using Block = std::array<char, kBlockBytes>;
  static void Encode(Block& block, std::string_view disk, const JournalRecord& r) {
    block.fill(0);
    std::memcpy(block.data(), kMagic.data(), kMagic.size());
    MetadataEncoding::Put(block.data() + 8, kVersion);
    std::memcpy(block.data() + 16, disk.data(), 32);
    MetadataEncoding::Put(block.data() + 48, r.chunk_journal_sn);
    MetadataEncoding::Put(block.data() + 56, r.id);
    MetadataEncoding::Put(block.data() + 64, r.length);
    MetadataEncoding::Put(block.data() + 72, r.seal_time);
    MetadataEncoding::Put(block.data() + 80, r.status.Encode(), 4);
    MetadataEncoding::Put(block.data() + 84, MetadataEncoding::Policy(r.options, r.recheck_pending), 4);
    MetadataEncoding::Put(block.data() + 88, r.options.capacity);
    MetadataEncoding::Put(block.data() + 96, r.logical_delete_sn);
    MetadataEncoding::Put(block.data() + 104, r.unique_id);
    MetadataEncoding::Put(block.data() + 112, r.replaces_unique_id);
    MetadataEncoding::Put(block.data() + 120, r.read_limit);
    MetadataEncoding::Put(block.data() + 128, r.install, 1);
    MetadataEncoding::PutControl(block.data() + 136, r.control, r.options);
    MetadataEncoding::Put(block.data() + 136 + MetadataEncoding::kControlBytes, r.options.creation_tag);
    MetadataEncoding::Put(block.data() + 4092, Crc32c({block.data(), 4092}), 4);
  }
  static bool Decode(const char* block, std::string_view disk, uint64_t expected, JournalRecord& r) {
    if (std::memcmp(block, kMagic.data(), kMagic.size()) || MetadataEncoding::Get(block + 8) != kVersion ||
        std::memcmp(block + 16, disk.data(), 32) || MetadataEncoding::Get(block + 48) != expected ||
        MetadataEncoding::Get(block + 4092, 4) != Crc32c({block, 4092}))
      return false;
    if (static_cast<unsigned char>(block[128]) > 1) return false;
    for (size_t i = 129; i < 136; ++i)
      if (block[i]) return false;
    for (size_t i = 144 + MetadataEncoding::kControlBytes; i < 4092; ++i)
      if (block[i]) return false;
    r = {MetadataEncoding::Get(block + 48),
         MetadataEncoding::Get(block + 56),
         MetadataEncoding::Get(block + 64),
         MetadataEncoding::Get(block + 72),
         ChunkStatus::Writable,
         {MetadataEncoding::Get(block + 88), false}};
    if (!r.status.Decode(MetadataEncoding::Get(block + 80, 4))) return false;
    r.read_limit = MetadataEncoding::Get(block + 120);
    r.install = block[128];
    if (!MetadataEncoding::ReadPolicy(MetadataEncoding::Get(block + 84, 4), r.status, r.options, r.recheck_pending))
      return false;
    r.options.creation_tag = MetadataEncoding::Get(block + 136 + MetadataEncoding::kControlBytes);
    r.logical_delete_sn = MetadataEncoding::Get(block + 96);
    r.unique_id = MetadataEncoding::Get(block + 104);
    r.replaces_unique_id = MetadataEncoding::Get(block + 112);
    if (!MetadataEncoding::GetControl(block + 136, r.control, r.options) || !r.ValidReplacement()) return false;
    if (r.unique_id && r.logical_delete_sn) return false;
    return !r.logical_delete_sn ||
           (r.logical_delete_sn < r.chunk_journal_sn && r.status == ChunkStatus::LogicalDeleted && !r.length &&
            !r.seal_time && r.options == ChunkCreateProfile{});
  }
};
class ChunkMetaCheckpointHeadFormat {
 public:
  static constexpr char kName[] = "chunk_meta_checkpoint.head";
  static constexpr char kTemporary[] = "chunk_meta_checkpoint.head.tmp";
  using Block = JournalFormat::Block;
  static void Encode(Block& b, const std::string& disk, const ChunkMetaCheckpointHead& head) {
    b.fill(0);
    std::memcpy(b.data(), "KYTECPH1", 8);
    std::memcpy(b.data() + 16, disk.data(), 32);
    MetadataEncoding::Put(b.data() + 48, head.current.cutoff);
    MetadataEncoding::Put(b.data() + 56, head.current.generation);
    MetadataEncoding::Put(b.data() + 64, head.previous.cutoff);
    MetadataEncoding::Put(b.data() + 72, head.previous.generation);
    MetadataEncoding::Put(b.data() + 4092, Crc32c({b.data(), 4092}), 4);
  }
  static bool Decode(const Block& b, const std::string& disk, ChunkMetaCheckpointHead& head) {
    if (std::memcmp(b.data(), "KYTECPH1", 8) || std::memcmp(b.data() + 16, disk.data(), 32) ||
        MetadataEncoding::Get(b.data() + 4092, 4) != Crc32c({b.data(), 4092}))
      return false;
    head = {{MetadataEncoding::Get(b.data() + 48), MetadataEncoding::Get(b.data() + 56)},
            {MetadataEncoding::Get(b.data() + 64), MetadataEncoding::Get(b.data() + 72)}};
    return head.previous.cutoff < head.current.cutoff && head.previous.generation < head.current.generation &&
           bool(head.previous.cutoff) == bool(head.previous.generation);
  }
};
class ChunkMetaCheckpointFormat {
 public:
  static constexpr std::string_view kFilePrefix = "chunk_meta_checkpoint.";
  static std::string FileName(uint64_t generation) {
    std::string name(kFilePrefix);
    name += std::to_string(generation);
    return name;
  }
  static bool ParseFileName(std::string_view name, uint64_t& generation) noexcept {
    return name.starts_with(kFilePrefix) &&
           kytestore::SystemUtil::ParseCanonicalUnsigned(name.substr(kFilePrefix.size()), generation);
  }
  static constexpr uint8_t kReplacement = 1U << 7;
  static constexpr size_t kHeaderSize = 256, kRecordSize = 256;
  static_assert(64 + MetadataEncoding::kControlBytes == kRecordSize - 4);
  static constexpr uint64_t kVersion = JournalFormat::kVersion;
  using Header = std::array<char, kHeaderSize>;
  using Record = std::array<char, kRecordSize>;
  static Header MakeHeader(std::string_view disk, uint64_t generation) {
    Header h{};
    std::memcpy(h.data(), "KYTEKV01", 8);
    MetadataEncoding::Put(h.data() + 8, generation);
    std::memcpy(h.data() + 16, disk.data(), 32);
    MetadataEncoding::Put(h.data() + 48, kVersion);
    MetadataEncoding::Put(h.data() + 60, Crc32c({h.data(), 60}), 4);
    return h;
  }
  static bool ValidHeader(const Header& h, std::string_view disk) {
    return !std::memcmp(h.data(), "KYTEKV01", 8) && !std::memcmp(h.data() + 16, disk.data(), 32) &&
           MetadataEncoding::Get(h.data() + 48) == kVersion && !MetadataEncoding::Get(h.data() + 56, 4) &&
           MetadataEncoding::Get(h.data() + 60, 4) == Crc32c({h.data(), 60});
  }
  static void EncodeRecord(char* p, uint64_t id, const ChunkState& state) {
    std::memset(p, 0, kRecordSize);
    MetadataEncoding::Put(p, id);
    MetadataEncoding::Put(p + 8, state.length);
    MetadataEncoding::Put(p + 16, state.read_limit);
    MetadataEncoding::Put(p + 24, state.unique_id);
    MetadataEncoding::Put(p + 32, state.seal_time);
    MetadataEncoding::Put(p + 40, state.chunk_journal_sn);
    MetadataEncoding::Put(p + 48, state.options.capacity);
    const auto policy = (MetadataEncoding::Policy(state.options, state.recheck_pending) << 4) | state.status.Encode();
    MetadataEncoding::Put(p + 56, state.options.creation_tag);
    MetadataEncoding::PutControl(p + 64, state, state.options, policy | (state.replacement ? kReplacement : 0));
    MetadataEncoding::Put(p + kRecordSize - 4, Crc32c({p, kRecordSize - 4}), 4);
  }
  static bool DecodeRecord(const Record& r, KVRecord& record) {
    const auto* p = r.data();
    if (MetadataEncoding::Get(p + kRecordSize - 4, 4) != Crc32c({p, kRecordSize - 4})) return false;
    uint8_t policy = 0;
    record = {MetadataEncoding::Get(p),
              {MetadataEncoding::Get(p + 8), ChunkStatus::Writable, MetadataEncoding::Get(p + 32),
               MetadataEncoding::Get(p + 40)},
              1};
    auto& state = record.state;
    state.options.capacity = MetadataEncoding::Get(p + 48);
    state.options.creation_tag = MetadataEncoding::Get(p + 56);
    if (!MetadataEncoding::GetControl(p + 64, state, state.options, &policy)) return false;
    state.replacement = policy & kReplacement;
    state.read_limit = MetadataEncoding::Get(p + 16);
    state.unique_id = MetadataEncoding::Get(p + 24);
    return state.unique_id && state.status.Decode(policy & 15) &&
           state.status.ValidFreezeOperationIdentity(state.freeze, state.target.revision) &&
           state.status.ValidBound(state.length, state.read_limit) &&
           MetadataEncoding::ReadPolicy((policy & ~kReplacement) >> 4, state.status, state.options,
                                        state.recheck_pending) &&
           ChunkFormat::ValidExtent(state.options.capacity, state.length);
  }
  static Record MakeFooter(uint64_t count, uint64_t generation, uint32_t crc, uint64_t cutoff,
                           const DiskSpaceUsage& space) {
    Record r{};
    std::memcpy(r.data(), "KYTEEND1", 8);
    MetadataEncoding::Put(r.data() + 8, count);
    MetadataEncoding::Put(r.data() + 16, generation);
    MetadataEncoding::Put(r.data() + 24, ~crc, 4);
    MetadataEncoding::Put(r.data() + 40, cutoff);
    MetadataEncoding::Put(r.data() + 48, space.logical_used_bytes);
    MetadataEncoding::Put(r.data() + 56, space.logical_capacity_bytes);
    MetadataEncoding::Put(r.data() + 64, space.physical_used_bytes.value_or(0));
    MetadataEncoding::Put(r.data() + 72, space.physical_used_bytes.has_value());
    MetadataEncoding::Put(r.data() + 32, ExtendCrc32c(Crc32c({r.data(), 32}), {r.data() + 36, kRecordSize - 36}), 4);
    return r;
  }
  static DiskSpaceUsage FooterSpace(const Record& r) {
    const char* p = r.data();
    return {MetadataEncoding::Get(p + 48), MetadataEncoding::Get(p + 56),
            MetadataEncoding::Get(p + 72) ? std::optional<uint64_t>(MetadataEncoding::Get(p + 64)) : std::nullopt};
  }
  static bool ValidFooter(const Record& r, uint64_t count, uint64_t generation, uint32_t crc) {
    const auto* p = r.data();
    return !std::memcmp(p, "KYTEEND1", 8) && MetadataEncoding::Get(p + 8) == count &&
           MetadataEncoding::Get(p + 16) == generation && MetadataEncoding::Get(p + 24, 4) == uint32_t(~crc) &&
           !MetadataEncoding::Get(p + 28, 4) && !MetadataEncoding::Get(p + 36, 4) &&
           MetadataEncoding::Get(p + 72) <= 1 && (MetadataEncoding::Get(p + 72) || !MetadataEncoding::Get(p + 64)) &&
           MetadataEncoding::Get(p + 32, 4) == ExtendCrc32c(Crc32c({p, 32}), {p + 36, kRecordSize - 36});
  }
};
}  // namespace kyte::v2::local
