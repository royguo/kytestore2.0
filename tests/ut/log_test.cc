#include "kytestore/log.h"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdio>
#include <thread>
#include <vector>

#include "stderr_capture.h"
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
  StderrCapture capture;
  unsigned formatted = 0;
  for (unsigned i = 0; i < 1000; ++i) LOG_EVERY_N_SECONDS(WARNING, 30, "sparse message %u", ++formatted);
  assert(formatted == 1);
  SetLevel(Level::OFF);
  LOG_EVERY_N_SECONDS(WARNING, 30, "disabled %u", ++formatted);
  assert(formatted == 1);
  SetLevel(Level::INFO);
  const Fields target{1, "node\nA", "disk\rB"};
  LOG(INFO, target, "target logged");
  const auto text = capture.Finish();
  assert(text.find("WARNING") != text.npos && text.find("sparse message 1") != text.npos);
  assert(text.find("node_id=node A disk_id=disk B unique_id=1") != text.npos);
  assert(std::count(text.begin(), text.end(), '\n') == 2);
  std::puts("PASS log rate boundary, concurrent election, suppressed formatting, disabled level");
  return 0;
}
}  // namespace kytestore::tests::log
