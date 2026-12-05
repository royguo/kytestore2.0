#pragma once

#include <cstdint>
#include <string_view>

#include "kytestore/cpp/status.h"

namespace kytestore::tests {

enum class ControlAttempt { Lookup, FreshWriter };

// A fresh Open has no user bytes in flight. A delayed grant can expire before the new handle is attached.
inline bool RetryableControl(kytestore_status_t code, ControlAttempt attempt) {
  return code == KYTESTORE_BUSY || code == KYTESTORE_UNAVAILABLE || code == KYTESTORE_IO_TIMEOUT ||
         code == KYTESTORE_DEADLINE_EXCEEDED ||
         (attempt == ControlAttempt::FreshWriter && (code == KYTESTORE_CONFLICT || code == KYTESTORE_OUTCOME_UNKNOWN));
}

// Transport failures are eligible for a read-only retry. A reported success with different bytes
// or length is an integrity failure, including when the destination still contains an earlier result.
inline Status CheckReadback(Status result, std::string_view actual, size_t transferred, std::string_view expected) {
  if (!result.ok() && transferred) return {KYTESTORE_CORRUPTION, "failed PRead published a byte count"};
  if (result.ok() && (transferred != expected.size() || actual != expected))
    return {KYTESTORE_CORRUPTION, "successful PRead returned different bytes or length"};
  return result;
}

// The application retries a read-only observation or writer acquisition before submitting any user bytes.
// The caller owns the time budget and backoff. A failed Append requires its own outcome reconciliation.
template <class Operation, class Wait>
Status AwaitControlReady(Operation operation, Wait wait, ControlAttempt attempt = ControlAttempt::Lookup) {
  for (;;) {
    auto s = operation();
    const bool lost_control_reply = s.code == KYTESTORE_OUTCOME_UNKNOWN &&
                                    (s.cause_code == KYTESTORE_IO_TIMEOUT || s.cause_code == KYTESTORE_UNAVAILABLE ||
                                     s.cause_code == KYTESTORE_DEADLINE_EXCEEDED);
    if (!RetryableControl(s.code, attempt) && !lost_control_reply) return s;
    if (!wait(s)) return s;
  }
}

// A single writer can reconcile a rejected or uncertain cut against its own last published extent.
// Reissue only after observing the original end. The caller verifies all retained bytes before its next mutation.
template <class Cut, class Inspect, class Wait>
Status ReconcileTailCut(uint64_t original_end, uint64_t requested_end, Cut cut, Inspect inspect, Wait wait) {
  for (;;) {
    auto status = cut();
    if (status.ok()) return status;
    if (status.code != KYTESTORE_CONFLICT && status.code != KYTESTORE_OUTCOME_UNKNOWN &&
        !RetryableControl(status.code, ControlAttempt::Lookup))
      return status;
    uint64_t observed = 0;
    auto snapshot = AwaitControlReady([&] { return inspect(observed); }, wait);
    if (!snapshot.ok()) return snapshot;
    if (observed == requested_end) return {};
    if (observed != original_end) return {KYTESTORE_CORRUPTION, "unexpected EOF while reconciling a tail cut"};
    if (!wait(status)) return status;
  }
}
}  // namespace kytestore::tests
