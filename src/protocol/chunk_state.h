#pragma once
#include <cstdint>

#include "kytestore/chunk_options.h"

namespace kytestore {
enum class ChunkStatus : std::uint8_t {
  Writable = KYTESTORE_CHUNK_WRITABLE,
  Sealed = KYTESTORE_CHUNK_SEALED_STATE,
  BrokenReadOnly = KYTESTORE_CHUNK_BROKEN_READONLY,
  LogicalDeleted = KYTESTORE_CHUNK_LOGICAL_DELETED,
  BrokenNotAvailable = KYTESTORE_CHUNK_BROKEN_NOT_AVAILABLE,
  Frozen = KYTESTORE_CHUNK_FROZEN_STATE
};
enum class ChunkPhase : uint8_t {
  Unsealed = KYTESTORE_PHASE_UNSEALED,
  Sealed = KYTESTORE_PHASE_SEALED,
  LogicalDeleted = KYTESTORE_PHASE_LOGICAL_DELETED,
  Frozen = KYTESTORE_PHASE_FROZEN
};
enum class ReplicaHealth : uint8_t {
  Healthy = KYTESTORE_HEALTH_HEALTHY,
  BrokenReadOnly = KYTESTORE_HEALTH_BROKEN_READONLY,
  BrokenNotAvailable = KYTESTORE_HEALTH_BROKEN_NOT_AVAILABLE
};

// The API summary is derived. Damage never reopens a sealed physical instance.
struct ChunkDisposition {
  ChunkPhase phase = ChunkPhase::Unsealed;        // Local lifecycle phase controlling mutations.
  ReplicaHealth health = ReplicaHealth::Healthy;  // Local integrity and readability classification.
  constexpr ChunkDisposition() = default;
  constexpr ChunkDisposition(ChunkStatus next) { Set(next); }
  constexpr bool operator==(const ChunkDisposition&) const = default;
  constexpr bool operator==(ChunkStatus other) const { return Summary() == other; }
  constexpr ChunkStatus HealthyStatus() const {
    switch (phase) {
      case ChunkPhase::Unsealed:
        return ChunkStatus::Writable;
      case ChunkPhase::Frozen:
        return ChunkStatus::Frozen;
      case ChunkPhase::Sealed:
        return ChunkStatus::Sealed;
      case ChunkPhase::LogicalDeleted:
        return ChunkStatus::LogicalDeleted;
    }
    return ChunkStatus::BrokenNotAvailable;
  }
  constexpr ChunkStatus Summary() const {
    if (health == ReplicaHealth::BrokenNotAvailable) return ChunkStatus::BrokenNotAvailable;
    if (health == ReplicaHealth::BrokenReadOnly) return ChunkStatus::BrokenReadOnly;
    return HealthyStatus();
  }
  constexpr void Set(ChunkStatus next) {
    switch (next) {
      case ChunkStatus::BrokenReadOnly:
        health = ReplicaHealth::BrokenReadOnly;
        return;
      case ChunkStatus::BrokenNotAvailable:
        health = ReplicaHealth::BrokenNotAvailable;
        return;
      case ChunkStatus::Writable:
        phase = ChunkPhase::Unsealed;
        break;
      case ChunkStatus::Frozen:
        phase = ChunkPhase::Frozen;
        break;
      case ChunkStatus::Sealed:
        phase = ChunkPhase::Sealed;
        break;
      case ChunkStatus::LogicalDeleted:
        phase = ChunkPhase::LogicalDeleted;
        break;
      default:
        phase = ChunkPhase(UINT8_MAX);
        break;
    }
    health = ReplicaHealth::Healthy;
  }
  constexpr ChunkDisposition& operator=(ChunkStatus next) {
    Set(next);
    return *this;
  }
  constexpr operator ChunkStatus() const { return Summary(); }
  constexpr uint32_t Encode() const { return uint32_t(phase) | (uint32_t(health) << 2); }
  constexpr bool Valid() const {
    return phase <= ChunkPhase::Frozen && health <= ReplicaHealth::BrokenNotAvailable &&
           (phase != ChunkPhase::LogicalDeleted || health == ReplicaHealth::Healthy);
  }
  constexpr bool ValidFreezeOperationIdentity(ChunkFreezeToken token, uint64_t seal_revision) const {
    if (phase == ChunkPhase::Frozen) return token.Valid();
    return token.Empty() || (phase == ChunkPhase::Sealed && token.Valid() && seal_revision);
  }
  constexpr bool Decode(uint64_t value) {
    if (value > UINT8_MAX) return false;
    ChunkDisposition decoded;
    decoded.phase = ChunkPhase(value & 3);
    decoded.health = ReplicaHealth(value >> 2);
    if (!decoded.Valid()) return false;
    *this = decoded;
    return true;
  }
  constexpr uint64_t ReadableEnd(uint64_t eof, uint64_t bound) const {
    return phase == ChunkPhase::LogicalDeleted || health == ReplicaHealth::BrokenNotAvailable
               ? 0
               : (bound < eof ? bound : eof);
  }
  constexpr bool ValidBound(uint64_t eof, uint64_t bound) const {
    return Valid() && (bound == UINT64_MAX || (health == ReplicaHealth::BrokenReadOnly && bound <= eof));
  }
};
}  // namespace kytestore
