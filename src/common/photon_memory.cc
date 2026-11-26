#include "kyte/photon_memory.h"

#include <photon/thread/stack-allocator.h>

#include <cerrno>

#include "kytestore/memory_budget.h"
namespace kyte::v2::local {
uint64_t PhotonMemory::stack_bytes_ = RuntimeDefaults::kFiberStackBytes;
static_assert(photon::DEFAULT_STACK_SIZE == RuntimeDefaults::kFiberStackBytes);
void* PhotonMemory::Allocate(void*, size_t bytes) {
  using namespace kytestore::memory;
  if (!TryCharge(bytes, MemoryKind::Stack)) {
    errno = ENOMEM;
    return nullptr;
  }
  void* pointer = photon::default_photon_thread_stack_alloc(nullptr, bytes);
  if (!pointer) ReleaseCharge(bytes, MemoryKind::Stack);
  return pointer;
}
void PhotonMemory::Free(void*, void* pointer, size_t bytes) {
  photon::default_photon_thread_stack_dealloc(nullptr, pointer, bytes);
  kytestore::memory::ReleaseCharge(bytes, kytestore::memory::MemoryKind::Stack);
}
void PhotonMemory::Install(uint64_t stack_bytes) {
  stack_bytes_ = stack_bytes;
  photon::set_photon_thread_stack_allocator({&Allocate, nullptr}, {&Free, nullptr});
}
}  // namespace kyte::v2::local
