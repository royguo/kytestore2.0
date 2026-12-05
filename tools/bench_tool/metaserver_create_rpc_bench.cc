#include <algorithm>
#include <barrier>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <string>
#include <thread>
#include <vector>

#include "kytestore/cpp/sdk.h"

namespace kytestore::bench {
using Clock = std::chrono::steady_clock;

static bool Parse(std::string_view text, unsigned& value) {
  const auto end = text.data() + text.size();
  auto [pos, ec] = std::from_chars(text.data(), end, value);
  return ec == std::errc{} && pos == end;
}

static double Percentile(std::vector<double>& values, size_t pct) {
  if (values.empty()) return 0;
  auto pos = values.begin() + (values.size() * pct + 99) / 100 - 1;
  std::nth_element(values.begin(), pos, values.end());
  return *pos;
}

static int Run(Sdk& sdk, std::string prefix, unsigned threads, size_t calls, unsigned occupied_pct) {
  const auto create = [&](std::string_view name, BlobId& id) {
    return sdk.CreateBlob({65536, ReplicaType::Replica, name, {}, 1}, id);
  };
  const auto occupied = prefix + "-occupied";
  BlobId existing{};
  if (!create(occupied, existing).ok()) return 1;
  std::vector<std::string> names(calls);
  std::vector<BlobId> ids(calls);
  std::vector<Status> status(calls);
  std::vector<double> us(calls);
  for (size_t i = 0; i < calls; ++i)
    names[i] = ((i + 1) * occupied_pct / 100 != i * occupied_pct / 100) ? occupied : prefix + "-" + std::to_string(i);
  std::barrier start(threads + 1);
  std::vector<std::thread> workers;
  for (unsigned t = 0; t < threads; ++t) {
    workers.emplace_back([&, t] {
      start.arrive_and_wait();
      for (size_t i = t; i < calls; i += threads) {
        const auto begin = Clock::now();
        status[i] = create(names[i], ids[i]);
        us[i] = std::chrono::duration<double, std::micro>(Clock::now() - begin).count();
      }
    });
  }
  const auto begin = Clock::now();
  start.arrive_and_wait();
  for (auto& worker : workers) worker.join();
  const auto seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  // Verify every name after the measured interval, including that rejected calls never replace the first owner.
  std::vector<double> refusals;
  for (size_t i = 0; i < calls; ++i) {
    const bool collision = names[i] == occupied;
    BlobId found{};
    const auto expected = collision ? existing : ids[i];
    if (status[i].code != (collision ? KYTESTORE_ALREADY_EXISTS : KYTESTORE_OK) ||
        (collision && (ids[i].high || ids[i].low)) || !expected.low || !sdk.LookupBlobId(names[i], found).ok() ||
        found.high != expected.high || found.low != expected.low) {
      std::fprintf(stderr, "Unexpected CreateBlob or lookup for %s: %s (%s)\n", names[i].c_str(),
                   kytestore_status_label(status[i].code), status[i].message.c_str());
      return 1;
    }
    if (collision) refusals.push_back(us[i]);
  }
  std::printf("%zu,%zu,%.2f,%.2f,%.2f,%.2f\n", calls - refusals.size(), refusals.size(), calls / seconds,
              Percentile(us, 50), Percentile(us, 99), Percentile(refusals, 99));
  return 0;
}
}  // namespace kytestore::bench

int main(int argc, char** argv) {
  unsigned threads = 0, calls = 0, occupied_pct = 0;
  using kytestore::bench::Parse;
  if (argc != 6 || !Parse(argv[3], threads) || !Parse(argv[4], calls) || !Parse(argv[5], occupied_pct) || !threads ||
      threads > 512 || calls < threads || calls > 1000000 || occupied_pct > 100) {
    std::fprintf(stderr, "Usage: metaserver_create_rpc_bench RS_HOST:PORT FRESH_PREFIX THREADS CALLS OCCUPIED_PCT\n");
    return 2;
  }
  kytestore::Sdk sdk;
  if (!sdk.Initialize({argv[1]}).ok()) return 1;
  return kytestore::bench::Run(sdk, argv[2], threads, calls, occupied_pct);
}
