#pragma once
#include <cstdint>

namespace kyte::control {
enum class FailureScope : uint8_t { Request, Endpoint, Dependency };
enum class Execution : uint8_t { NoEffectThisAttempt, MayHaveApplied, OperationDecided };

// Control replies distinguish a failed attempt from a durable answer to the logical operation.
struct ReplyHint {
  FailureScope scope = FailureScope::Request;            // Authority or endpoint scope of the result.
  Execution execution = Execution::NoEffectThisAttempt;  // Evidence about whether the request executed.
  constexpr unsigned Encode() const { return unsigned(scope) * 3 + unsigned(execution); }
  static constexpr bool Decode(uint64_t value, ReplyHint& out) {
    if (value > 8 || (value % 3 == unsigned(Execution::OperationDecided) && value / 3 != 0)) return false;
    out = {static_cast<FailureScope>(value / 3), static_cast<Execution>(value % 3)};
    return true;
  }
};
}  // namespace kyte::control
