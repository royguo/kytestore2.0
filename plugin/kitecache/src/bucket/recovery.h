#pragma once

#include <atomic>

#include "kytestore/cpp/status.h"

namespace kytestore::kitecache {
// A failed compaction can leave RocksDB returning the same error to foreground writes. A failure
// of its private output says nothing about the published inputs. Keep the callback signal separate
// from the controller's decision so a new job racing DB::Open cannot be cleared by Restored().
class BucketRecovery {
 public:
  void CompactionFailed() { compaction_ = true; }
  void Quarantine() { action_ = Action::kReplace; }
  bool Pending() const { return compaction_ || action_ != Action::kNone; }

  // Called after the old engine has drained, with admission closed. Keep the selected action across
  // inconclusive restore attempts. A compaction error takes precedence over a sticky foreground error.
  bool BeginRecheck() {
    if (!compaction_) return false;
    action_ = Action::kRecheck;
    compaction_ = false;
    return true;
  }
  bool Replacing() const { return action_ == Action::kReplace; }
  bool Rechecking() const { return action_ == Action::kRecheck; }
  void Restored() { action_ = Action::kNone; }

 private:
  enum class Action { kNone, kRecheck, kReplace };
  std::atomic<Action> action_{Action::kNone};  // Foreground quarantine or controller action until installation.
  std::atomic<bool> compaction_{false};        // Set by the RocksDB listener, consumed only after engine shutdown.
};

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
