#pragma once
#include <sys/uio.h>

#include <algorithm>
#include <cstdint>
#include <span>

namespace kytestore::wire {
// A single scatter receive can overwrite an earlier output before its CRC has been consumed. Return the
// longest prefix that can be received and checked together. Ordered buffers take one pass.
inline size_t DisjointPrefix(std::span<const iovec> buffers) {
  uintptr_t end = 0;
  for (size_t i = 0; i < buffers.size(); ++i) {
    auto base = reinterpret_cast<uintptr_t>(buffers[i].iov_base);
    if (!buffers[i].iov_len) continue;
    if (base < end) {
      for (const auto& other : buffers.first(i)) {
        auto prior = reinterpret_cast<uintptr_t>(other.iov_base);
        if (other.iov_len &&
            ((base >= prior && base - prior < other.iov_len) || (prior > base && prior - base < buffers[i].iov_len)))
          return i;
      }
    }
    end = std::max(end, base + buffers[i].iov_len);
  }
  return buffers.size();
}
}  // namespace kytestore::wire
