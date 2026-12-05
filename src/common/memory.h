#pragma once

#include <cstddef>
#include <memory>
#include <new>
#include <utility>

namespace kytestore::memory {
// Ordinary process memory. The executable selects jemalloc or the system
// allocator at link time; this API never initializes SPDK or allocates DMA.
inline void* Allocate(std::size_t bytes, std::size_t alignment = alignof(std::max_align_t)) {
  if (alignment <= __STDCPP_DEFAULT_NEW_ALIGNMENT__) return ::operator new(bytes ? bytes : 1);
  return ::operator new(bytes ? bytes : 1, std::align_val_t(alignment));
}
inline void Free(void* pointer, std::size_t alignment = alignof(std::max_align_t)) noexcept {
  if (alignment <= __STDCPP_DEFAULT_NEW_ALIGNMENT__)
    ::operator delete(pointer);
  else
    ::operator delete(pointer, std::align_val_t(alignment));
}
template <class T, class... Args>
T* New(Args&&... args) {
  void* storage = Allocate(sizeof(T), alignof(T));
  try {
    return ::new (storage) T(std::forward<Args>(args)...);
  } catch (...) {
    Free(storage, alignof(T));
    throw;
  }
}
template <class T>
void Delete(T* pointer) noexcept {
  if (!pointer) return;
  pointer->~T();
  Free(pointer, alignof(T));
}
template <class T>
struct Deleter {
  void operator()(T* pointer) const noexcept { Delete(pointer); }
};
template <class T>
using UniquePtr = std::unique_ptr<T, Deleter<T>>;
template <class T, class... Args>
UniquePtr<T> MakeUnique(Args&&... args) {
  return UniquePtr<T>(New<T>(std::forward<Args>(args)...));
}
}  // namespace kytestore::memory
