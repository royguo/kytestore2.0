#pragma once
#include <cstddef>

#include "kytestore/c/disk_seal.h"

namespace kytestore::protocol {
using DiskSeal = kytestore_disk_seal_t;
inline constexpr size_t kDiskSealBytes = 6 * sizeof(uint64_t);  // Six encoded 64-bit fields with no padding.
inline constexpr size_t kDiskSealBatch = 32;    // Upper bound on Chunk decisions in one target-bound data RPC.
inline constexpr size_t kDiskSealReport = 128;  // Bounded number of independent CS confirmations in one MS RPC.
}  // namespace kytestore::protocol
