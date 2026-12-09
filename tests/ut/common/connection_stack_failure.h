#pragma once

#include <photon/thread/stack-allocator.h>

#include <cassert>
#include <cerrno>

#include "kytestore/c/io_limits.h"

namespace kytestore::tests {
// Install before starting a test worker and restore after it joins. Other Photon stack sizes retain their allocator.
class ConnectionStackFailure {
 public:
  ConnectionStackFailure() : original_(photon::get_photon_thread_stack_allocator()) {
    assert(photon::set_photon_thread_stack_allocator(*this) == 0);
  }
  ~ConnectionStackFailure() { assert(photon::set_photon_thread_stack_allocator(original_) == 0); }
  ConnectionStackFailure(const ConnectionStackFailure&) = delete;
  ConnectionStackFailure& operator=(const ConnectionStackFailure&) = delete;

  void* alloc(size_t bytes) {
    if (bytes == KYTESTORE_DATA_CONNECTION_STACK_BYTES) {
      errno = ENOMEM;
      return nullptr;
    }
    return original_.alloc(bytes);
  }
  void dealloc(void* pointer, size_t bytes) { original_.dealloc(pointer, bytes); }
  size_t trim(size_t keep_bytes) { return original_.trim(keep_bytes); }
  photon::StackPoolStats stats() { return original_.stats(); }

 private:
  photon::StackAllocator original_;  // Previous process allocator, retained across this isolated test.
};
}  // namespace kytestore::tests
