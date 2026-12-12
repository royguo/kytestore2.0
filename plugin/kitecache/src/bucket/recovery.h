#pragma once

#include "kytestore/cpp/status.h"

namespace kytestore::kitecache {
inline bool TransientReadFailure(kytestore_status_t code) {
  return code == KYTESTORE_UNAVAILABLE || code == KYTESTORE_DEADLINE_EXCEEDED || code == KYTESTORE_IO_TIMEOUT ||
         code == KYTESTORE_BUSY || code == KYTESTORE_IO_ERROR;
}

inline bool DamagedInput(kytestore_status_t code) {
  switch (code) {
    case KYTESTORE_CHUNK_DELETED:
    case KYTESTORE_CHUNK_BROKEN:
    case KYTESTORE_INVALID_PAGE:
    case KYTESTORE_READ_PAST_END:
    case KYTESTORE_CRC_FAILED:
    case KYTESTORE_CORRUPTION:
      return true;
    default:
      return false;
  }
}

inline bool RetryRestore(const Status& s) {
  if (TransientReadFailure(s.code) || s.code == KYTESTORE_NO_SPACE) return true;
  // A failed map refresh leaves the original input error first. Isolate this bucket while retrying
  // its head. Lease conflicts and ambiguous publications must still abort activation.
  return (s.code == KYTESTORE_NOT_FOUND || DamagedInput(s.code)) && TransientReadFailure(s.cause_code);
}

// Only for reads of a directory or immutable file named by an authoritative head. A KV miss,
// an unconfirmed writer output or a temporarily unreachable ChunkServer cannot establish loss.
inline bool ConfirmedFileLoss(const Status& s) {
  if (TransientReadFailure(s.cause_code)) return false;
  if (s.code == KYTESTORE_NOT_FOUND) return true;
  // A retry on an exhausted replica set can retain the first source failure as its cause.
  return DamagedInput(s.code == KYTESTORE_UNAVAILABLE ? s.cause_code : s.code);
}
}  // namespace kytestore::kitecache
