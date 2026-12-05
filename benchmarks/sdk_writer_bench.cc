#include <algorithm>
#include <barrier>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "kytestore/cpp/sdk.h"

namespace kytestore::benchmarks {
using Clock = std::chrono::steady_clock;
static void Check(const Status& s, const char* operation) {
  if (!s.ok())
    throw std::runtime_error(std::string(operation) + " " + kytestore_status_label(s.code) + " " + s.message);
}
struct Sample {
  BlobId id{};                    // Blob independently owned by this writer.
  Clock::time_point first{};      // First foreground Append invocation.
  Clock::time_point last{};       // Last validated Append receipt.
  unsigned busy_retries = 0;      // Explicit application retries of definitively rejected metadata calls.
  double sync_ms = 0;             // Optional explicit Sync latency in milliseconds; zero when disabled.
  double close_ms = 0;            // Foreground Close latency in milliseconds.
  std::vector<double> append_ms;  // Individual Append latencies in milliseconds.
  std::string error;              // Nonempty invalidates the entire sample.
};
static double Ms(Clock::duration d) { return std::chrono::duration<double, std::milli>(d).count(); }
static double P99(std::vector<double>& values) {
  std::sort(values.begin(), values.end());
  return values[values.size() - 1 - values.size() / 100];
}

static int Run(int argc, char** argv) {
  if (argc != 8) throw std::runtime_error("RS WRITERS BLOBS BLOB_MIB APPEND_KIB IO_THREADS LANES");
  const unsigned writers = std::stoul(argv[2]), count = std::stoul(argv[3]), threads = std::stoul(argv[6]);
  const uint64_t size = std::stoull(argv[4]) << 20, block = std::stoull(argv[5]) << 10;
  if (!writers || writers > count || count % writers || block < 4096 || !count || !block || size % block ||
      block > (64U << 20) || !size)
    throw std::runtime_error("invalid concurrency or sizes");
  const bool sync_before_close = std::getenv("KYTE_BENCH_SYNC_BEFORE_CLOSE");
  SdkOptions options{argv[1]};
  options.io_threads = threads;
  options.connections_per_disk = std::stoul(argv[7]);
  options.max_inflight_rpcs = 256;
  options.max_memory_bytes = UINT64_C(4) << 30;
  options.request_timeout_ms = 30000;
  options.read_timeout_ms = options.write_timeout_ms = 5000;
  Sdk sdk;
  Check(sdk.Initialize(options), "initialize");
  std::vector<Sample> samples(count);
  std::vector<std::string> data(writers, std::string(block, 0));
  for (unsigned i = 0; i < writers; ++i) {
    uint32_t seed = i + 1;
    for (auto& byte : data[i]) {
      seed = seed * 1664525U + 1013904223U;
      byte = char(seed >> 24);
    }
  }
  Clock::time_point begin;
  std::clock_t cpu_start{};
  std::barrier gate(writers, [&]() noexcept {
    cpu_start = std::clock();
    begin = Clock::now();
  });
  std::barrier phase(writers);
  std::vector<std::thread> callers;
  const auto prefix = "sdk-writers-" + std::to_string(Clock::now().time_since_epoch().count()) + "-";
  for (unsigned i = 0; i < writers; ++i)
    callers.emplace_back([&, i] {
      gate.arrive_and_wait();
      for (unsigned n = i; n < count; n += writers) {
        auto& sample = samples[n];
        try {
          auto control = [&](const char* operation, auto&& call) {
            const auto until = Clock::now() + std::chrono::seconds(30);
            for (;;) {
              auto status = call();
              if (status.code != KYTESTORE_BUSY || Clock::now() >= until) {
                Check(status, operation);
                return;
              }
              ++sample.busy_retries;
              std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
          };
          auto name = prefix + std::to_string(n);
          control("create", [&] {
            return sdk.CreateBlob({size, ReplicaType::EcUaw, name, {4, 2, 512U << 10}, 0, size}, sample.id);
          });
          BlobHandle handle;
          control("open", [&] { return sdk.OpenBlob(sample.id, BlobOpenMode::Append, handle); });
          sample.append_ms.reserve(size / block);
          phase.arrive_and_wait();
          sample.first = Clock::now();
          for (uint64_t at = 0; at < size; at += block) {
            BlobAppendResult result;
            auto start = Clock::now();
            Check(handle.Append(data[i], result), "append");
            sample.last = Clock::now();
            if (result.offset != at || result.length != block) throw std::runtime_error("incorrect Append range");
            sample.append_ms.push_back(Ms(sample.last - start));
          }
          phase.arrive_and_wait();
          if (sync_before_close) {
            uint64_t synced_end = 0;
            const auto sync = Clock::now();
            control("sync", [&] { return handle.Sync(synced_end); });
            sample.sync_ms = Ms(Clock::now() - sync);
            if (synced_end != size) throw std::runtime_error("incorrect Sync EOF");
          }
          const auto close = Clock::now();
          control("close", [&] { return handle.Close(); });
          sample.close_ms = Ms(Clock::now() - close);
        } catch (const std::exception& ex) {
          sample.error = ex.what();
          phase.arrive_and_drop();
          return;
        }
      }
    });
  for (auto& thread : callers) thread.join();
  const auto end = Clock::now();
  const double cpu_cores = (std::clock() - cpu_start) * 1000.0 / CLOCKS_PER_SEC / Ms(end - begin);
  double append_window_ms = 0;
  for (unsigned base = 0; base < count; base += writers) {
    auto first = end, last = begin;
    for (unsigned i = base; i < base + writers; ++i) {
      first = std::min(first, samples[i].first);
      last = std::max(last, samples[i].last);
    }
    append_window_ms += Ms(last - first);
  }
  unsigned retries = 0, verification_retries = 0;
  const char* recheck = std::getenv("KYTE_BENCH_VERIFY_READ_RETRY_MS");
  const auto retry_window = std::chrono::milliseconds(recheck ? std::stoul(recheck) : 0);
  std::vector<double> closes, syncs, appends;
  // Time only acknowledged user bytes. Reopen every Blob and check both ends, outside the throughput window.
  for (unsigned i = 0; i < count; ++i) {
    auto& s = samples[i];
    if (!s.error.empty() || s.append_ms.empty())
      throw std::runtime_error("writer " + std::to_string(i) + ": " + s.error);
    retries += s.busy_retries;
    closes.push_back(s.close_ms);
    syncs.push_back(s.sync_ms);
    appends.insert(appends.end(), s.append_ms.begin(), s.append_ms.end());
    BlobHandle reader;
    Check(sdk.OpenBlob(s.id, BlobOpenMode::ReadOnly, reader), "reopen");
    for (uint64_t at : {uint64_t{0}, size - 4096}) {
      char bytes[4096];
      size_t got = 0;
      // The default verifies the first reply. An optional recovery window counts explicit application retries
      // outside the timed workload. Even a transient error must expose zero valid bytes.
      const auto until = Clock::now() + retry_window;
      for (;;) {
        const auto status = reader.PRead(at, bytes, sizeof(bytes), got);
        if (status.ok()) break;
        if (got != 0) throw std::runtime_error("failed verification read exposed partial bytes");
        const bool transient = status.code == KYTESTORE_UNAVAILABLE || status.code == KYTESTORE_IO_TIMEOUT ||
                               status.code == KYTESTORE_DEADLINE_EXCEEDED;
        if (!transient || Clock::now() >= until) Check(status, "read");
        ++verification_retries;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
      if (got != sizeof(bytes) ||
          std::string_view(bytes, got) != std::string_view(data[i % writers]).substr(at % block, got))
        throw std::runtime_error("incorrect published bytes");
    }
    Check(reader.Close(), "close reader");
  }
  const double mib = double(size) * count / (1U << 20);
  std::printf(
      "writers,blobs,blob_mib,append_kib,io_threads,lanes,logical_mib,append_window_ms,foreground_ms,append_mib_s,blob_"
      "mib_s,append_p99_ms,close_p99_ms,control_busy_retries,sdk_cpu_cores,sync_p99_ms,verification_read_retries\n");
  std::printf("%u,%u,%llu,%llu,%u,%u,%.0f,%.3f,%.3f,%.2f,%.2f,%.3f,%.3f,%u,%.2f,%.3f,%u\n", writers, count,
              (unsigned long long)(size >> 20), (unsigned long long)(block >> 10), threads,
              options.connections_per_disk, mib, append_window_ms, Ms(end - begin), mib * 1000 / append_window_ms,
              mib * 1000 / Ms(end - begin), P99(appends), P99(closes), retries, cpu_cores, P99(syncs),
              verification_retries);
  std::fflush(stdout);
  return 0;
}
}  // namespace kytestore::benchmarks
int main(int argc, char** argv) {
  try {
    return kytestore::benchmarks::Run(argc, argv);
  } catch (const std::exception& ex) {
    std::fprintf(stderr, "%s\n", ex.what());
    return 1;
  }
}
