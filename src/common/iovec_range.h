#pragma once
#include <sys/uio.h>

#include <algorithm>
#include <cstddef>
#include <span>

namespace kytestore {
// Visit the nonempty scatter/gather segments covering [skip, skip + bytes) without allocating.
// A false return means the buffers could not supply the entire range.
template <class Visitor>
bool VisitIovecRange(std::span<const iovec> buffers, size_t skip, size_t bytes, const Visitor& visit) {
  if (!bytes) return true;
  for (const auto& part : buffers) {
    if (skip >= part.iov_len) {
      skip -= part.iov_len;
      continue;
    }
    if (!part.iov_base) return false;
    const auto n = std::min(bytes, part.iov_len - skip);
    visit(iovec{static_cast<char*>(part.iov_base) + skip, n});
    bytes -= n;
    if (!bytes) return true;
    skip = 0;
  }
  return false;
}
}  // namespace kytestore
