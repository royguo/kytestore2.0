#pragma once
#ifdef KYTE_BLOB_DATA_CLIENT
#include "../client/native_control.h"
#endif
#include "blob_deadline.h"

namespace kytestore::blob {
// A synchronous control transport may block on DNS, polling or backoff. Run
// these calls away from both network owners and Blob coordinator workers.
class BlobControlExecutor {
 public:
  template <class Fn>
  static auto Call(Fn fn) -> decltype(fn()) {
#ifdef KYTE_BLOB_DATA_CLIENT
    if (kytestore_io_current()) {
      const auto deadline = BlobDeadline::Current();
      return client::NativeControl::Call([&] {
        BlobDeadline scope(deadline);
        return fn();
      });
    }
#endif
    return fn();
  }
};
}  // namespace kytestore::blob
