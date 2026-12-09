#pragma once
#include <exception>

#include "sdk_runtime.h"

namespace kytestore::client {
// Run a blocking control transport on bounded native workers. The calling fiber retains the borrowed
// arguments and result until completion. A caller with no managed Photon context already owns a native lane.
class NativeControl {
 public:
  template <class Fn>
  static auto Call(Fn fn) -> decltype(fn()) {
    if (!kytestore_io_current()) return fn();
    decltype(fn()) result{};
    std::exception_ptr error;
    auto task = [&] {
      try {
        result = fn();
      } catch (...) {
        error = std::current_exception();
      }
    };
    const auto code = kytestore_io_call_native([](void* p) { (*static_cast<decltype(task)*>(p))(); }, &task);
    if (code) result.code = static_cast<decltype(result.code)>(code);
    if (error) std::rethrow_exception(error);
    return result;
  }
};
}  // namespace kytestore::client
