#pragma once

#include "kytestore/sdk_status.h"

namespace kytestore::tests {

// The application retries a read-only lookup or writer acquisition before submitting any user bytes.
// The caller owns the time budget and backoff. A failed Append requires its own outcome reconciliation.
template <class Operation, class Wait>
Status AwaitControlReady(Operation operation, Wait wait) {
  for (;;) {
    auto s = operation();
    if (s.code != KYTESTORE_BUSY && s.code != KYTESTORE_UNAVAILABLE && s.code != KYTESTORE_IO_TIMEOUT &&
        s.code != KYTESTORE_DEADLINE_EXCEEDED)
      return s;
    if (!wait(s)) return s;
  }
}
}  // namespace kytestore::tests
