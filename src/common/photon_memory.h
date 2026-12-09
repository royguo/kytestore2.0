#pragma once
#include <photon/thread/thread.h>

#include <cstddef>
#include <new>
#include <type_traits>
#include <utility>

#include "service/chunkserver_options.h"
namespace kyte::v2::local {
class PhotonMemory {
 public:
  // Process startup only; preserves the provider's guard-page behavior.
  static void Install(uint64_t stack_bytes = RuntimeDefaults::kFiberStackBytes);
  static uint64_t StackBytes() noexcept { return stack_bytes_; }
  // Pinned Photon's thread_create11 assumes allocation succeeds. Our callback
  // construction checks failure first and never adds a dispatch heap object.
  template <class Function>
  static photon::thread* Create(Function callback, size_t stack_bytes = StackBytes()) {
    static_assert(std::is_trivially_copyable_v<Function> && std::is_trivially_destructible_v<Function> &&
                  sizeof(Function) < UINT16_MAX && alignof(Function) <= alignof(std::max_align_t));
    auto* thread = photon::thread_create(
        [](void*) -> void* {
          auto* function = photon::thread_reserved_space<Function>(photon::CURRENT);
          (*function)();
          return nullptr;
        },
        nullptr, stack_bytes, sizeof(Function));
    if (thread) new (photon::thread_reserved_space<Function>(thread)) Function(callback);
    return thread;
  }

  // Photon calls the allocator synchronously in thread_create. Only this handler's stack is outside the budget.
  template <class Function>
  static photon::thread* CreateConnection(Function callback, size_t stack_bytes) {
    const ConnectionScope scope;
    return Create(callback, stack_bytes);
  }

 private:
  struct ConnectionScope {
    bool previous = std::exchange(creating_connection_, true);  // Restore the allocation class after thread creation.
    ~ConnectionScope() { creating_connection_ = previous; }
  };
  static thread_local bool creating_connection_;
  static void* Allocate(void*, size_t);
  static void Free(void*, void*, size_t);
  static uint64_t stack_bytes_;
};
}  // namespace kyte::v2::local
