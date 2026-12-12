#pragma once

#include "kytestore/cpp/status.h"

namespace kytestore::kitecache {
inline bool RetryRestore(const Status& s) {
  switch (s.code) {
    case KYTESTORE_UNAVAILABLE:
    case KYTESTORE_DEADLINE_EXCEEDED:
    case KYTESTORE_IO_TIMEOUT:
    case KYTESTORE_BUSY:
    case KYTESTORE_IO_ERROR:
    case KYTESTORE_NO_SPACE:
      return true;
    default:
      return false;
  }
}

// Only for reads of a directory or immutable file named by an authoritative head. A KV miss,
// an unconfirmed writer output or a temporarily unreachable ChunkServer cannot establish loss.
inline bool ConfirmedFileLoss(const Status& s) {
  // A failed metadata refresh can leave the old source code in front of a transient cause.
  if (s.cause_code == KYTESTORE_UNAVAILABLE || s.cause_code == KYTESTORE_DEADLINE_EXCEEDED ||
      s.cause_code == KYTESTORE_IO_TIMEOUT || s.cause_code == KYTESTORE_BUSY || s.cause_code == KYTESTORE_IO_ERROR)
    return false;
  if (s.code == KYTESTORE_NOT_FOUND) return true;
  // A retry on an exhausted replica set can retain the first source failure as its cause.
  const auto code = s.code == KYTESTORE_UNAVAILABLE ? s.cause_code : s.code;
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
}  // namespace kytestore::kitecache
