// Linked into our executables only, never the installable Client shared library.
#include <malloc.h>

#include <cstdlib>
#include <new>

#include "kytestore/memory_budget.h"

namespace kytestore::memory {
class ProcessAllocator {
 public:
  static void* Allocate(size_t size, size_t alignment);
  static void Free(void* pointer) noexcept;
};
inline void* ProcessAllocator::Allocate(size_t size, size_t alignment) {
  if (!size) size = 1;
  if (!TryCharge(size, MemoryKind::Heap)) throw std::bad_alloc();
  void* pointer = nullptr;
  if (alignment <= alignof(std::max_align_t))
    pointer = std::malloc(size);
  else if (::posix_memalign(&pointer, alignment, size) != 0)
    pointer = nullptr;
  if (!pointer) {
    ReleaseCharge(size, MemoryKind::Heap);
    throw std::bad_alloc();
  }
  const auto actual = ::malloc_usable_size(pointer);
  // Account allocator size classes, without adding a header to every object.
  if (actual > size && !TryCharge(actual - size, MemoryKind::Heap)) {
    std::free(pointer);
    ReleaseCharge(size, MemoryKind::Heap);
    throw std::bad_alloc();
  }
  return pointer;
}
inline void ProcessAllocator::Free(void* pointer) noexcept {
  if (!pointer) return;
  const auto bytes = ::malloc_usable_size(pointer);
  std::free(pointer);
  ReleaseCharge(bytes, MemoryKind::Heap);
}
}  // namespace kytestore::memory
void* operator new(size_t n) { return kytestore::memory::ProcessAllocator::Allocate(n, alignof(std::max_align_t)); }
void* operator new[](size_t n) { return ::operator new(n); }
void* operator new(size_t n, std::align_val_t alignment) {
  return kytestore::memory::ProcessAllocator::Allocate(n, size_t(alignment));
}
void* operator new[](size_t n, std::align_val_t alignment) { return ::operator new(n, alignment); }
void* operator new(size_t n, const std::nothrow_t&) noexcept {
  try {
    return ::operator new(n);
  } catch (...) {
    return nullptr;
  }
}
void* operator new[](size_t n, const std::nothrow_t& t) noexcept { return ::operator new(n, t); }
void* operator new(size_t n, std::align_val_t a, const std::nothrow_t&) noexcept {
  try {
    return ::operator new(n, a);
  } catch (...) {
    return nullptr;
  }
}
void* operator new[](size_t n, std::align_val_t a, const std::nothrow_t& t) noexcept { return ::operator new(n, a, t); }
void operator delete(void* p) noexcept { kytestore::memory::ProcessAllocator::Free(p); }
void operator delete[](void* p) noexcept { kytestore::memory::ProcessAllocator::Free(p); }
void operator delete(void* p, size_t) noexcept { kytestore::memory::ProcessAllocator::Free(p); }
void operator delete[](void* p, size_t) noexcept { kytestore::memory::ProcessAllocator::Free(p); }
void operator delete(void* p, std::align_val_t) noexcept { kytestore::memory::ProcessAllocator::Free(p); }
void operator delete[](void* p, std::align_val_t) noexcept { kytestore::memory::ProcessAllocator::Free(p); }
void operator delete(void* p, size_t, std::align_val_t) noexcept { kytestore::memory::ProcessAllocator::Free(p); }
void operator delete[](void* p, size_t, std::align_val_t) noexcept { kytestore::memory::ProcessAllocator::Free(p); }
void operator delete(void* p, const std::nothrow_t&) noexcept { kytestore::memory::ProcessAllocator::Free(p); }
void operator delete[](void* p, const std::nothrow_t&) noexcept { kytestore::memory::ProcessAllocator::Free(p); }
void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept {
  kytestore::memory::ProcessAllocator::Free(p);
}
void operator delete[](void* p, std::align_val_t, const std::nothrow_t&) noexcept {
  kytestore::memory::ProcessAllocator::Free(p);
}
