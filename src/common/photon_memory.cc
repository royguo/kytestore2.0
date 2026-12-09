#include "common/photon_memory.h"

#include <photon/thread/arch.h>
#include <photon/thread/stack-allocator.h>
#include <sys/mman.h>

#include <cerrno>
#include <mutex>
#include <unordered_set>

#include "common/memory_budget.h"
namespace kyte::v2::local {
uint64_t PhotonMemory::stack_bytes_ = RuntimeDefaults::kFiberStackBytes;
thread_local bool PhotonMemory::creating_connection_ = false;
// Photon supplies only the address and size on free. Track the small set of budgeted stacks, so data connections
// add no registry entries and can migrate or finish on a different native thread.
static std::mutex managed_mutex;
static std::unordered_set<void*> managed_stacks;
static_assert(photon::DEFAULT_STACK_SIZE == RuntimeDefaults::kFiberStackBytes);
void* PhotonMemory::Allocate(void*, size_t bytes) {
  using namespace kytestore::memory;
  if (creating_connection_) {
    void* pointer = photon::default_photon_thread_stack_alloc(nullptr, bytes);
    // The pinned provider ignores a failed guard-page mprotect when Linux runs out of VM mappings.
    // Verify the guard at cold accept, before handing this stack to a data handler.
    if (!pointer || ::mprotect(pointer, photon::PAGE_SIZE, PROT_NONE) == 0) return pointer;
    photon::default_photon_thread_stack_dealloc(nullptr, pointer, bytes);
    errno = ENOMEM;
    return nullptr;
  }
  if (!TryCharge(bytes, MemoryKind::Stack)) {
    errno = ENOMEM;
    return nullptr;
  }
  void* pointer = photon::default_photon_thread_stack_alloc(nullptr, bytes);
  if (pointer) {
    try {
      std::lock_guard lock(managed_mutex);
      managed_stacks.insert(pointer);
      return pointer;
    } catch (const std::bad_alloc&) {
      photon::default_photon_thread_stack_dealloc(nullptr, pointer, bytes);
      errno = ENOMEM;
    }
  }
  ReleaseCharge(bytes, MemoryKind::Stack);
  return nullptr;
}
void PhotonMemory::Free(void*, void* pointer, size_t bytes) {
  {
    std::lock_guard lock(managed_mutex);
    if (managed_stacks.erase(pointer)) kytestore::memory::ReleaseCharge(bytes, kytestore::memory::MemoryKind::Stack);
  }
  photon::default_photon_thread_stack_dealloc(nullptr, pointer, bytes);
}
void PhotonMemory::Install(uint64_t stack_bytes) {
  stack_bytes_ = stack_bytes;
  photon::set_photon_thread_stack_allocator({&Allocate, nullptr}, {&Free, nullptr});
}
}  // namespace kyte::v2::local
