#pragma once
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <latch>
#include <random>
#include <thread>
#include <vector>

#include "../tools/arguments.h"

namespace kytestore::bench {
using tools::Arguments;
using Clock = std::chrono::steady_clock;

struct Load {
  unsigned workers;     // Independent closed-loop callers, each keeping at most one RPC outstanding.
  unsigned operations;  // Measured operations per caller, excluding setup and readback.
  unsigned fault_ppm;   // Chance per million of rejecting an operation before it reaches the service.
  unsigned delay_ppm;   // Chance per million of delaying a measured operation before submission.
  unsigned delay_us;    // Injected delay in microseconds for a selected operation.
  uint64_t seed;        // Reproducible per-worker impairment streams.
  explicit Load(const Arguments& a)
      : workers(a.Number("--workers", 4U)),
        operations(a.Number("--operations", 128U)),
        fault_ppm(a.Number("--fault-ppm", 0U)),
        delay_ppm(a.Number("--delay-ppm", 1'000'000U)),
        delay_us(a.Number("--delay-us", 0U)),
        seed(a.Number<uint64_t>("--seed", 1)) {
    if (!workers || workers > 256 || !operations || uint64_t(workers) * operations > 10'000'000 ||
        fault_ppm > 1'000'000 || delay_ppm > 1'000'000 || delay_us > 60'000'000)
      throw std::invalid_argument("invalid worker count, operation budget, probability or delay");
  }
};
inline constexpr const char* kLoadUsage =
    "--workers N --operations N (per worker) --seed N --fault-ppm N --delay-ppm N --delay-us N";
inline std::string RunName(const Arguments& a) {
  return std::string(a.Get("--prefix", "kyte-bench")) + "/" +
         std::to_string(std::chrono::system_clock::now().time_since_epoch().count()) + "-" + std::to_string(getpid());
}
inline void Check(const auto& result) {
  if (!result.ok())
    throw std::runtime_error(result.message.empty() ? "RPC failed, code=" + std::to_string(int(result.code))
                                                    : result.message);
}
// A local subcommand executes its compiled sibling in the build tree or relocatable package.
inline int LocalDriver(const char* name, int argc, char** argv) {
  auto path = std::filesystem::read_symlink("/proc/self/exe").parent_path() / name;
  std::vector<char*> args{const_cast<char*>(name)};
  args.insert(args.end(), argv + 2, argv + argc);
  args.push_back(nullptr);
  execv(path.c_str(), args.data());
  throw std::system_error(errno, std::generic_category(), path.string());
}

template <class Operation>
void Measure(const Load& load, std::string_view mode, Operation operation) {
  struct Lane {
    std::vector<uint64_t> latency;  // Successful operation latency in microseconds.
    uint64_t bytes = 0;             // Confirmed logical payload bytes.
    unsigned injected = 0;          // Skipped before dispatch and excluded from throughput.
    unsigned delayed = 0;           // Operations delayed by the generator.
    std::string error;              // First unexpected result from this caller.
  };
  std::vector<Lane> lanes(load.workers);
  for (auto& lane : lanes) lane.latency.reserve(load.operations);
  std::latch ready(load.workers), start(1);
  std::vector<std::thread> workers;
  workers.reserve(load.workers);
  try {
    for (unsigned w = 0; w < load.workers; ++w)
      workers.emplace_back([&, w] {
        auto& lane = lanes[w];
        std::mt19937_64 rng(load.seed + w);
        std::uniform_int_distribution<unsigned> ppm(0, 999999);
        ready.count_down();
        start.wait();
        try {
          for (unsigned i = 0; i < load.operations; ++i) {
            if (load.fault_ppm && ppm(rng) < load.fault_ppm) {
              ++lane.injected;
              continue;
            }
            auto t = Clock::now();
            if (load.delay_us && ppm(rng) < load.delay_ppm) {
              ++lane.delayed;
              std::this_thread::sleep_for(std::chrono::microseconds(load.delay_us));
            }
            lane.bytes += operation(w, i);
            lane.latency.push_back(std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t).count());
          }
        } catch (const std::exception& e) {
          lane.error = e.what();
        }
      });
  } catch (...) {
    start.count_down();
    for (auto& worker : workers) worker.join();
    throw;
  }
  ready.wait();
  auto begin = Clock::now();
  start.count_down();
  for (auto& worker : workers) worker.join();
  auto seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  std::vector<uint64_t> times;
  uint64_t bytes = 0, injected = 0, delayed = 0, failures = 0;
  for (auto& lane : lanes) {
    bytes += lane.bytes;
    injected += lane.injected;
    delayed += lane.delayed;
    if (!lane.error.empty()) {
      if (!failures++) std::cerr << lane.error << '\n';
    }
    times.insert(times.end(), lane.latency.begin(), lane.latency.end());
  }
  std::sort(times.begin(), times.end());
  auto pct = [&](unsigned q) { return times.empty() ? 0 : times[(times.size() * q + 99) / 100 - 1]; };
  std::cout << "{\"operation\":\"" << mode << "\",\"workers\":" << load.workers << ",\"successful\":" << times.size()
            << ",\"injected\":" << injected << ",\"delayed\":" << delayed << ",\"errors\":" << failures
            << ",\"bytes\":" << bytes << ",\"seconds\":" << seconds << ",\"ops_s\":" << times.size() / seconds
            << ",\"mib_s\":" << bytes / (1048576.0 * seconds) << ",\"p50_us\":" << pct(50) << ",\"p99_us\":" << pct(99)
            << "}\n";
  if (failures) throw std::runtime_error("workload failed; no failed mutation was replayed");
}
}  // namespace kytestore::bench
