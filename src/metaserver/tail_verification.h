#pragma once

#include <functional>

#include "common/io_deadline.h"
#include "metaserver/maintenance.h"

namespace kyte::meta {
class TailVerification {
 public:
  // Data inputs are unpadded user bytes. Redo inputs are decoded, packet-sized parity equations.
  using Read = std::function<Status(const ReplicaSlot&, uint64_t offset, size_t length, std::string&)>;
  // Long EC computations borrow the caller's arguments until completion. The storage adapter can move them
  // off its I/O owner; the standalone policy and its tests execute them inline.
  using Compute = Status (*)(const std::function<Status()>&);
  static Status Verify(
      const VerifyTailWork&, const v2::local::IoDeadline&, const Read&, VerifiedTail&,
      Compute compute = [](const std::function<Status()>& job) { return job(); });
  static Digest Hash(std::string_view);
  static std::string Parity(std::string_view tail, uint32_t packet, uint16_t data_units, uint16_t ordinal);
};
}  // namespace kyte::meta
