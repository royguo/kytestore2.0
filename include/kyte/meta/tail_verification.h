#pragma once

#include <functional>

#include "kyte/io_deadline.h"
#include "kyte/meta/maintenance.h"

namespace kyte::meta {
class TailVerification {
 public:
  // Data inputs are unpadded user bytes. Redo inputs are decoded, packet-sized parity equations.
  using Read = std::function<Status(const ReplicaSlot&, uint64_t offset, size_t length, std::string&)>;
  static Status Verify(const VerifyTailWork&, const v2::local::IoDeadline&, const Read&, VerifiedTail&);
  static Digest Hash(std::string_view);
  static std::string Parity(std::string_view tail, uint32_t packet, uint16_t data_units, uint16_t ordinal);
};
}  // namespace kyte::meta
