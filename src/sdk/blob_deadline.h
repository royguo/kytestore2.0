#pragma once

#include "kyte/io_deadline.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include "../client/sdk_runtime.h"
#endif
#include <utility>

namespace kytestore::blob {
// Capture the absolute expiry at admission. Every unit worker borrows it for
// the duration of this call, including connection binding and control retries.
class BlobDeadline {
 public:
  using Deadline = kyte::v2::local::IoDeadline;
  explicit BlobDeadline(Deadline d, uint64_t receipt = UINT64_MAX) : previous_(Current()) {
#ifdef KYTE_BLOB_DATA_CLIENT
    if (auto* task = kytestore_io_current())
      task->blob_deadline_us = d.ExpiresUs();
    else
      current_ = d;
    if (receipt != UINT64_MAX) previous_receipt_ = kytestore_client_exchange_receipt_deadline(receipt);
    previous_client_ = kytestore_client_exchange_deadline(d.ExpiresUs() == UINT64_MAX ? 0 : d.ExpiresUs());
#else
    current_ = d;
#endif
  }
  ~BlobDeadline() {
#ifdef KYTE_BLOB_DATA_CLIENT
    if (previous_receipt_ != UINT64_MAX) kytestore_client_exchange_receipt_deadline(previous_receipt_);
    kytestore_client_exchange_deadline(previous_client_);
    if (auto* task = kytestore_io_current()) {
      task->blob_deadline_us = previous_.ExpiresUs();
      return;
    }
#endif
    current_ = previous_;
  }
  BlobDeadline(const BlobDeadline&) = delete;
  static uint64_t Receipt() noexcept {
#ifdef KYTE_BLOB_DATA_CLIENT
    return kytestore_client_exchange_receipt_deadline(UINT64_MAX);
#else
    return 0;
#endif
  }
  static Deadline Current() noexcept {
#ifdef KYTE_BLOB_DATA_CLIENT
    if (auto* task = kytestore_io_current()) return Deadline::Until(task->blob_deadline_us);
#endif
    return current_;
  }

 private:
  inline static thread_local Deadline current_;
  Deadline previous_;
#ifdef KYTE_BLOB_DATA_CLIENT
  uint64_t previous_client_, previous_receipt_ = UINT64_MAX;
#endif
};
}  // namespace kytestore::blob
