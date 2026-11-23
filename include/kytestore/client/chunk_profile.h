#pragma once

#include "kytestore/replica_type.h"
#include <cstdint>

namespace kytestore::client {
struct ChunkCreateProfile {
  std::uint64_t capacity = 0;
  bool preallocate = false;
  ReplicaType replica_type = ReplicaType::Replica1;
  uint16_t ec_shard_index = KYTESTORE_NO_EC_SHARD;
  constexpr bool operator==(const ChunkCreateProfile& other) const noexcept {
    return capacity == other.capacity && preallocate == other.preallocate &&
           replica_type == other.replica_type && ec_shard_index == other.ec_shard_index;
  }

  constexpr bool ValidProfile() const noexcept {
    if (replica_type == ReplicaType::Ec6_3) return ec_shard_index < 9;
    return (replica_type == ReplicaType::Replica1 || replica_type == ReplicaType::Replica3) &&
           ec_shard_index == KYTESTORE_NO_EC_SHARD;
  }
  // Bits 1..7 stay clear for lifecycle metadata. The default profile encodes as zero.
  constexpr uint32_t Flags() const noexcept {
    const uint32_t shard = ec_shard_index == KYTESTORE_NO_EC_SHARD ? 0 : uint32_t(ec_shard_index) + 1;
    return uint32_t(preallocate) | ((uint32_t(replica_type) - 1) << 8) | (shard << 16);
  }
  constexpr bool SetFlags(uint64_t flags) noexcept {
    if (flags & ~UINT64_C(0x000f0301)) return false;
    preallocate = flags & 1;
    replica_type = ReplicaType(1 + ((flags >> 8) & 3));
    const auto shard = flags >> 16;
    ec_shard_index = shard ? uint16_t(shard - 1) : KYTESTORE_NO_EC_SHARD;
    return ValidProfile();
  }
};
}
