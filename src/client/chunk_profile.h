#pragma once

#include <cstdint>

#include "kytestore/replica_type.h"

namespace kytestore::client {
struct ChunkCreateProfile {
  static constexpr uint64_t kDefaultCapacityBytes = UINT64_C(64) << 20;
  std::uint64_t capacity = 0;  // Requested logical capacity in bytes.
  bool preallocate = false;    // Request eager physical allocation.
  // Optional header diagnostics. Local identity and storage policy exclude these hints.
  ReplicaType replica_type = ReplicaType::Replica;  // Diagnostic redundancy tag recorded in the header.
  uint16_t ec_shard_index = KYTESTORE_NO_EC_SHARD;  // Ordinal of an EC shard, or the no-shard sentinel.
  // Opaque ownership proof for conditional discovery of an interrupted Create. Zero means untagged.
  uint64_t creation_tag = 0;  // Creation token for conditional discovery of a private unit.
  constexpr bool operator==(const ChunkCreateProfile&) const noexcept = default;
  constexpr bool SameStorage(const ChunkCreateProfile& other) const noexcept {
    return capacity == other.capacity && preallocate == other.preallocate;
  }
  constexpr bool ValidProfile() const noexcept {
    // The diagnostic tag occupies one byte in Create. Its meaning belongs to the caller.
    return uint32_t(replica_type) >= 1 && uint32_t(replica_type) <= 256;
  }
  // Bits 1..7 stay clear for lifecycle metadata. The default profile encodes as zero.
  constexpr uint32_t Flags() const noexcept {
    const uint32_t shard = ec_shard_index == KYTESTORE_NO_EC_SHARD ? 0 : uint32_t(ec_shard_index) + 1;
    return uint32_t(preallocate) | ((uint32_t(replica_type) - 1) << 8) | (shard << 16);
  }
  constexpr bool SetFlags(uint64_t flags) noexcept {
    if (flags & ~UINT64_C(0xffffff01)) return false;
    preallocate = flags & 1;
    replica_type = ReplicaType(1 + ((flags >> 8) & 255));
    const auto shard = flags >> 16;
    ec_shard_index = shard ? uint16_t(shard - 1) : KYTESTORE_NO_EC_SHARD;
    return true;
  }
};
}  // namespace kytestore::client
