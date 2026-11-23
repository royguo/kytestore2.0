#pragma once

#include "kytestore/replica_type.h"
#include "kytestore/sdk_status.h"
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>

namespace kytestore {
struct BlobCreateOptions {
  explicit constexpr BlobCreateOptions(ReplicaType type) noexcept : replica_type(type) {}
  ReplicaType replica_type;  // Fixed for the lifetime of the created Blob.
};

struct BlobAppendResult : Status {
  uint64_t blob_offset = UINT64_MAX;  // Start of the confirmed range, if any.
  uint64_t confirmed_bytes = 0;
};

// Public contract for a logical object. Implementations own the Chunk mapping
// and cursor. Offsets in this interface are measured from the start of the Blob.
class Blob {
 public:
  virtual ~Blob() = default;
  virtual BlobAppendResult Append(std::string_view data) = 0;
  virtual Status Read(uint64_t blob_offset, size_t length, std::string& output) = 0;
};

// Contract only. A concrete service and an open-by-identity API require the
// distributed metadata layer. Create supplies a handle on success.
class BlobSdk {
 public:
  virtual ~BlobSdk() = default;
  virtual Status CreateBlob(const BlobCreateOptions& options, std::unique_ptr<Blob>& output) = 0;
};
}  // namespace kytestore
