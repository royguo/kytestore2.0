#pragma once
#include "kyte/protocol/metadata_format.h"

namespace kyte::v2::local {
// The first physical 4 KiB page binds the logical ID to its local incarnation. The encoder writes fields at
// explicit offsets, zeros the reserved area and stores a CRC32C in the final four bytes. Use Encode and
// Decode for the disk representation.
struct ChunkHeader {
  static constexpr std::string_view kMagic = "KYTECHNK";
  static constexpr size_t kChecksumOffset = kPageBytes - sizeof(uint32_t);
  uint64_t id = 0;               // Logical Chunk ID bound by the disk header.
  uint64_t unique_id = 0;        // Local physical incarnation included in data-page CRCs to detect a misplaced page.
  uint64_t create_time_us = 0;   // Creation time in microseconds since the Unix epoch.
  ChunkCreateProfile options{};  // Persisted capacity, allocation and replica profile.

  static Result NewUniqueId(uint64_t& value);
  Result Initialize(uint64_t chunk_id, uint64_t instance, ChunkCreateProfile create_options);
  void Encode(Page& page) const {
    page.fill(std::byte{});
    char* p = reinterpret_cast<char*>(page.data());
    std::memcpy(p, kMagic.data(), kMagic.size());
    MetadataEncoding::Put(p + 8, ChunkFormat::kChunkFormat, 4);
    MetadataEncoding::Put(p + 12, options.preallocate, 4);
    MetadataEncoding::Put(p + 16, id);
    MetadataEncoding::Put(p + 24, unique_id);
    MetadataEncoding::Put(p + 32, create_time_us);
    MetadataEncoding::Put(p + 40, options.capacity);
    MetadataEncoding::Put(p + 48, uint16_t(options.replica_type), 2);
    MetadataEncoding::Put(p + 50, options.ec_shard_index, 2);
    MetadataEncoding::Put(p + 52, options.creation_tag);
    MetadataEncoding::Put(p + kChecksumOffset, Crc32c({p, kChecksumOffset}), 4);
  }
  static bool Decode(const Page& page, ChunkHeader& header) {
    const char* p = reinterpret_cast<const char*>(page.data());
    const auto flags = MetadataEncoding::Get(p + 12, 4);
    if (std::memcmp(p, kMagic.data(), kMagic.size()) || MetadataEncoding::Get(p + 8, 4) != ChunkFormat::kChunkFormat ||
        flags > 1 || MetadataEncoding::Get(p + kChecksumOffset, 4) != Crc32c({p, kChecksumOffset}) ||
        !std::all_of(p + 60, p + kChecksumOffset, [](char c) { return c == 0; }))
      return false;
    header = {MetadataEncoding::Get(p + 16),
              MetadataEncoding::Get(p + 24),
              MetadataEncoding::Get(p + 32),
              {MetadataEncoding::Get(p + 40), bool(flags), kytestore::ReplicaType(MetadataEncoding::Get(p + 48, 2)),
               uint16_t(MetadataEncoding::Get(p + 50, 2)), MetadataEncoding::Get(p + 52)}};
    return header.unique_id && header.create_time_us && ChunkFormat::ValidExtent(header.options.capacity, 0);
  }
  static bool Matches(const Page& page, uint64_t id, const ChunkState& state) {
    ChunkHeader header;
    return Decode(page, header) && header.id == id && header.unique_id == state.unique_id &&
           header.options.SameStorage(state.options) && header.options.creation_tag == state.options.creation_tag;
  }
};
}  // namespace kyte::v2::local
