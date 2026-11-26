#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "kytestore/c/blob.h"

namespace kytestore {
using BlobId = kytestore_blob_id_t;

struct BlobCreateOptions {
  static constexpr uint64_t kMaxCapacityBytes = KYTESTORE_BLOB_MAX_CAPACITY_BYTES;
  uint64_t capacity_bytes = 0;                      // Maximum retained logical bytes, from one byte through 128 GiB.
  ReplicaType replica_type = ReplicaType::Replica;  // Protection scheme selected at creation.
  std::string_view blob_name{};                     // Required and borrowed for the duration of CreateBlob.
  EcLayout ec{};                                    // Zero selects the default 8+3 layout with 64 KiB packets.
  uint16_t replica_count = 0;  // Replica: 1..64, or zero for the default of three. EC requires zero.
};

struct BlobNamePage {
  std::vector<std::string> names;  // Owned names in byte order for this page.
  bool has_more = false;           // Another page exists after the last returned name.
};
}  // namespace kytestore
