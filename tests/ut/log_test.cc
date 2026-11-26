#include "kytestore/log.h"

#include <unistd.h>

#include <atomic>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <thread>
#include <vector>
namespace kytestore::tests::log {
int Entry(int, char**) {
  using namespace kytestore::logging;
  RateLimit limiter;
  assert(limiter.Allow(10, 20));
  assert(!limiter.Allow(29, 20));
  assert(limiter.Allow(30, 20));
  std::atomic<unsigned> accepted{0};
  std::vector<std::thread> threads;
  for (unsigned i = 0; i < 16; ++i)
    threads.emplace_back([&] {
      if (limiter.Allow(50, 20)) ++accepted;
    });
  for (auto& thread : threads) thread.join();
  assert(accepted == 1);
  auto path = (std::filesystem::temp_directory_path() / "kytestore-log-XXXXXX").string();
  const int fd = ::mkstemp(path.data());
  assert(fd >= 0 && ::unlink(path.c_str()) == 0);
  FILE* captured = ::fdopen(fd, "w+");
  assert(captured);
  const int old = dup(STDERR_FILENO);
  assert(old >= 0 && dup2(fileno(captured), STDERR_FILENO) >= 0);
  unsigned formatted = 0;
  for (unsigned i = 0; i < 1000; ++i) LOG_EVERY_N_SECONDS(WARNING, 30, "sparse message %u", ++formatted);
  assert(formatted == 1);
  SetLevel(Level::OFF);
  LOG_EVERY_N_SECONDS(WARNING, 30, "disabled %u", ++formatted);
  assert(formatted == 1);
  SetLevel(Level::INFO);
  std::fflush(stderr);
  assert(dup2(old, STDERR_FILENO) >= 0);
  close(old);
  std::rewind(captured);
  char line[4096];
  assert(std::fgets(line, sizeof(line), captured));
  assert(std::strstr(line, "WARNING") && std::strstr(line, "sparse message 1"));
  assert(!std::fgets(line, sizeof(line), captured));
  std::fclose(captured);
  std::puts("PASS log rate boundary, concurrent election, suppressed formatting, disabled level");
  return 0;
}
}  // namespace kytestore::tests::log
