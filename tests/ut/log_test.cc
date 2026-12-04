#include "kytestore/common/log.h"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <cstdio>
#include <thread>
#include <vector>

#include "kytestore/request_context.h"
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
  StderrCapture boundary;
  SetProcessIdentity("owner", "fallback");
  kytestore::tracing::Context ctx{};
  ctx.unique_id = UINT64_MAX;
  ctx.trace.trace_id = UINT64_MAX;
  const auto prior = kytestore::tracing::Context::SetNative(&ctx);
  Write(Level::ERROR, "/tmp/file.cc", 4, Fields{{}, std::string_view("explicit\0hidden", 15), {}}, "body\n%s", "end");
  kytestore::tracing::Context::SetNative(prior);
  const std::string large(4096, 'X');
  errno = EAGAIN;
  Write(Level::INFO, "log.cc", 12, "%s", large.c_str());
  assert(errno == EAGAIN);
  const auto lines = boundary.Finish();
  const auto split = lines.find('\n');
  assert(lines.starts_with("[ERROR ") && split != lines.npos);
  assert(
      lines.substr(0, split).ends_with(" ms file.cc:4] node_id=explicit disk_id=fallback "
                                       "unique_id=18446744073709551615 trace_id=18446744073709551615 body end"));
  const std::string_view second(lines.data() + split + 1, lines.size() - split - 1);
  assert(second.size() == 2047 && second.ends_with("XX\n"));
  assert(second.find(" ms log.cc:12] node_id=owner disk_id=fallback unique_id=0 XXX") != second.npos);
  assert(std::count(second.begin(), second.end(), '\n') == 1);
  std::puts("PASS log rate boundary, concurrent election, suppressed formatting, disabled level");
  return 0;
}
}  // namespace kytestore::tests::log
