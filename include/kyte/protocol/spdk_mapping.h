#pragma once

#include "kyte/protocol/chunk_header.h"

namespace kyte::v2::local {
class SpdkMappingFormat {
 public:
  inline static constexpr char kStoreType[] = "KyteChunkV7";
  inline static constexpr char kRecordAttr[] = "kyte.chunk-identity.v1";
  inline static constexpr char kRepairAttr[] = "kyte.repair-identity.v1";
  inline static constexpr char kIdentityAttr[] = "kyte.disk-identity.v3";
  using Record = std::array<char, 20>;
  static Record Encode(uint64_t id, uint64_t unique_id) {
    Record record{};
    MetadataEncoding::Put(record.data(), id);
    MetadataEncoding::Put(record.data() + 8, unique_id);
    MetadataEncoding::Put(record.data() + 16, Crc32c({record.data(), 16}), 4);
    return record;
  }
  static bool Decode(const char* bytes, uint64_t& id, uint64_t& unique_id) {
    id = MetadataEncoding::Get(bytes);
    unique_id = MetadataEncoding::Get(bytes + 8);
    return unique_id && MetadataEncoding::Get(bytes + 16, 4) == Crc32c({bytes, 16});
  }
};
}  // namespace kyte::v2::local
