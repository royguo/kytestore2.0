#pragma once

#include "kytestore/cpp/status.h"
#include "protocol/read_sources.h"

namespace kytestore::blob {
// Per physical extent, restricted to copies in the adopted placement. A failed copy cannot prove
// that every copy is bad while another is unreachable. Never expose a hard error as the cause of
// an inconclusive read: consumers use that field when deciding whether to discard a file.
class ReplicaReadErrors {
 public:
  static bool Damaged(kytestore_status_t code) {
    using kyte::protocol::ReadSources;
    // A binding conflict requires a fresh map. The current owner has not verified this copy yet.
    return ReadSources::IntegrityError(code) || code == KYTESTORE_NOT_FOUND || code == KYTESTORE_CHUNK_DELETED ||
           code == KYTESTORE_READ_PAST_END || code == KYTESTORE_CHUNK_BROKEN;
  }

  // A map lookup can fail independently of the data. Never substitute catalog corruption for
  // evidence about the bytes of a replica whose read was inconclusive.
  static kytestore_status_t RefreshCause(kytestore_status_t code, kytestore_status_t cause,
                                         kytestore_status_t refresh) {
    if (code == KYTESTORE_UNAVAILABLE && (cause || Damaged(refresh))) return cause;
    return refresh;
  }

  void Observe(kytestore_status_t code, bool skipped = false) {
    if (skipped) code = KYTESTORE_UNAVAILABLE;
    if (Damaged(code)) {
      damage_ = code;
    } else if (!temporary_ || temporary_ == KYTESTORE_UNAVAILABLE || code == KYTESTORE_IO_TIMEOUT) {
      temporary_ = code;
    }
  }

  Status Finish(Status status) const {
    if (temporary_ && damage_) return {KYTESTORE_UNAVAILABLE, "replica read inconclusive", temporary_};
    // A cooldown rejection can carry the last observed CRC error. It is not a fresh read.
    const auto code = temporary_ ? temporary_ : damage_;
    if (code && status.code != code) return {code, "no replica served the extent"};
    if (status.code == KYTESTORE_UNAVAILABLE && Damaged(status.cause_code)) status.cause_code = KYTESTORE_OK;
    return status;
  }

 private:
  kytestore_status_t damage_ = KYTESTORE_OK;     // Source error on a copy that was actually read.
  kytestore_status_t temporary_ = KYTESTORE_OK;  // Timeout, admission error or untried copy.
};
}  // namespace kytestore::blob
