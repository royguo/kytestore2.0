#pragma once

#include <algorithm>
#include <chrono>
#include <thread>

#include "blob_deadline.h"

namespace kytestore::blob {
// Use the same absolute deadline on a native caller and a client IO worker. Parking a coroutine
// allows other columns and the writer heartbeat to progress during a rejected request's backoff.
inline bool WaitForBlobRetry(uint64_t delay_us) {
  delay_us = std::min(delay_us, BlobDeadline::Current().Remaining());
  if (!delay_us) return false;
#ifdef KYTE_BLOB_DATA_CLIENT
  if (auto* task = kytestore_io_current())
    kytestore_io_park(task, delay_us);
  else
#endif
    std::this_thread::sleep_for(std::chrono::microseconds(delay_us));
  return !BlobDeadline::Current().Expired();
}
}  // namespace kytestore::blob
