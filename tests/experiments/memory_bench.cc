#include <dlfcn.h>
#include <sys/resource.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <iostream>

#include "kytestore/memory.h"
struct Object {
  std::uint64_t data[8];  // Payload used to exercise allocator reuse.
  explicit Object(std::uint64_t n) : data{n} {}
};
int main() {
  using namespace kytestore::memory;
  constexpr std::size_t rounds = 20000, width = 256;
  std::array<Object*, width> objects{};
  std::uint64_t checksum = 0;
  auto begin = std::chrono::steady_clock::now();
  for (std::size_t r = 0; r < rounds; ++r) {
    for (std::size_t i = 0; i < width; ++i) objects[i] = New<Object>(r + i);
    for (std::size_t i = 0; i < width; ++i) {
      checksum += objects[i]->data[0];
      Delete(objects[i]);
    }
  }
  auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - begin).count();
  Dl_info info{};
  dladdr(dlsym(RTLD_DEFAULT, "malloc"), &info);
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  std::cout << "allocator,operations,ns_per_new_delete,rss_kib,checksum\n"
            << info.dli_fname << ',' << rounds * width << ',' << double(ns) / (rounds * width) << ',' << usage.ru_maxrss
            << ',' << checksum << '\n';
}
