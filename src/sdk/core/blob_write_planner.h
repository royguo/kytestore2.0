#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>

#include "kytestore/c/io_limits.h"
#include "kytestore/chunk_options.h"

namespace kytestore::blob {
// Select complete stripes already available in this Append and group. One also selects the regular tail path.
class BlobWritePlanner {
 public:
  static constexpr unsigned Stripes(uint64_t group_bytes, uint32_t stripe_bytes, uint32_t packet_bytes,
                                    uint32_t batch_bytes, size_t cached_tail, uint64_t group_eof) noexcept {
    const auto available = std::min<uint64_t>(group_bytes, batch_bytes);
    if (cached_tail || !stripe_bytes || available < 2ULL * stripe_bytes || !packet_bytes ||
        packet_bytes > KYTESTORE_IO_HARD_LIMIT / 2 || group_eof % stripe_bytes)
      return 1;
    // Each stripe adds one scatter segment and one packet to each column's physical Append.
    return std::min<uint64_t>(
        {available / stripe_bytes, ChunkSdkOptions::kMaxAppendBatch, KYTESTORE_IO_HARD_LIMIT / packet_bytes});
  }
};
}  // namespace kytestore::blob
