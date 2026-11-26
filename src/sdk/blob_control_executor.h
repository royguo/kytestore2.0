#pragma once
#include <exception>

#include "blob_condition.h"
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
      decltype(fn()) result;
      const auto deadline = BlobDeadline::Current();
      std::exception_ptr error;
      auto task = [&] {
        try {
          BlobDeadline scope(deadline);
          result = fn();
        } catch (...) {
          error = std::current_exception();
        }
      };
      const auto code = Run([](void* p) { (*static_cast<decltype(task)*>(p))(); }, &task);
      if (code) result.code = static_cast<decltype(result.code)>(code);
      if (error) std::rethrow_exception(error);
      return result;
    }
#endif
    return fn();
  }

 private:
  static int Run(void (*)(void*), void*);
};
}  // namespace kytestore::blob
