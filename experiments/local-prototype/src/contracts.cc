#include "kyte/contracts.h"

#include <limits>
#include <stdexcept>
namespace kyte::v2 {
void Protection::Validate() const {
  if (kind == ProtectionKind::kReplication) {
    if (data != 1 || parity < 1 || parity > 7) throw std::invalid_argument("replication requires 2..8 replicas");
  } else if (kind == ProtectionKind::kReedSolomon) {
    if (data < 2 || parity < 1 || uint32_t(data) + parity > 255)
      throw std::invalid_argument("invalid GF(256) EC geometry");
  } else {
    throw std::invalid_argument("unknown protection kind");
  }
}
uint64_t Protection::PhysicalBytes(uint64_t bytes) const {
  Validate();
  if (!bytes || bytes % kPageSize) throw std::invalid_argument("IO must be nonempty and 4KiB aligned");
  uint64_t pages = bytes / kPageSize;
  uint64_t fragment_pages = pages / data + (pages % data != 0);
  uint64_t fragments = uint64_t(data) + parity;
  if (fragment_pages > std::numeric_limits<uint64_t>::max() / kPageSize / fragments)
    throw std::overflow_error("physical size overflow");
  return fragment_pages * kPageSize * fragments;
}
void ValidateRange(uint64_t capacity, uint64_t offset, uint64_t length) {
  if (!capacity || capacity % kPageSize || !length || offset % kPageSize || length % kPageSize || offset > capacity ||
      length > capacity - offset)
    throw std::invalid_argument("invalid aligned chunk range");
}
}  // namespace kyte::v2
