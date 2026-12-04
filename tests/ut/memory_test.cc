#include "kytestore/memory.h"

#include <dlfcn.h>

#include <atomic>
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <thread>
#include <vector>
namespace kytestore::tests::memory {
struct alignas(4096) Aligned {
  char value[4096]{};  // Page-sized aligned payload used by the allocation test.
};
struct Object {
  static inline std::atomic<int> live{0};
  int value;  // Integer payload checked across construction and destruction.
  explicit Object(int v) : value(v) { ++live; }
  ~Object() { --live; }
};
struct Throws {
  Throws() { throw 42; }
};
int Entry(int, char**) {
  using namespace kytestore::memory;
  Dl_info info{};
  assert(dladdr(dlsym(RTLD_DEFAULT, "malloc"), &info));
#ifdef KYTE_PROCESS_JEMALLOC
  assert(std::strstr(info.dli_fname, "jemalloc"));
#else
  assert(!std::strstr(info.dli_fname, "jemalloc"));
#endif
  auto p = MakeUnique<Aligned>();
  assert(reinterpret_cast<std::uintptr_t>(p.get()) % 4096 == 0);
  assert(p->value[10] == 0);
  try {
    auto* unused = New<Throws>();
    (void)unused;
    assert(false);
  } catch (int value) {
    assert(value == 42);
  }
  std::vector<Object*> objects;
  for (int i = 0; i < 10000; ++i) objects.push_back(New<Object>(i));
  std::thread other([&] {
    for (int i = 0; i < 10000; ++i) {
      assert(objects[i]->value == i);
      Delete(objects[i]);
    }
  });
  other.join();
  assert(Object::live == 0);
  Delete<Object>(nullptr);
  std::cout << "PASS allocator=" << info.dli_fname << "; alignment, constructors, exceptions, cross-thread free\n";
  return 0;
}
}  // namespace kytestore::tests::memory
