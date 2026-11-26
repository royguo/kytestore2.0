#pragma once
#include <photon/thread/thread-key.h>

#include <new>

#include "kytestore/request_context.h"

namespace kytestore::tracing {
// Install once per connection or client lane. Photon can switch fibers at every IO wait.
class PhotonContextScope {
 public:
  explicit PhotonContextScope(Context& context) {
    if (Key() == photon::THREAD_KEYS_MAX) throw std::bad_alloc();
    previous_ = Current();
    if (photon::thread_setspecific(Key(), &context)) throw std::bad_alloc();
    Context::SetFiberLookup(&Current);
  }
  ~PhotonContextScope() { photon::thread_setspecific(Key(), previous_); }
  PhotonContextScope(const PhotonContextScope&) = delete;
  PhotonContextScope& operator=(const PhotonContextScope&) = delete;

 private:
  static photon::thread_key_t Key() noexcept {
    static const auto key = [] {
      photon::thread_key_t value = 0;
      return photon::thread_key_create(&value, nullptr) == 0 ? value : photon::thread_key_t(photon::THREAD_KEYS_MAX);
    }();
    return key;
  }
  static Context* Current() noexcept {
    return photon::CURRENT ? static_cast<Context*>(photon::thread_getspecific(Key())) : nullptr;
  }
  Context* previous_ = nullptr;
};
}  // namespace kytestore::tracing
