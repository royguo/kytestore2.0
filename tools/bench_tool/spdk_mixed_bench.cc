#include <photon/common/alog.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <pthread.h>
#include <sched.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstring>
#include <iostream>
#include <thread>
#include <vector>

#include "chunkserver/spdk_chunk.h"
#include "kytestore/chunk_sdk.h"
using namespace kyte::v2::local;
using Clock = std::chrono::steady_clock;
template <class R>
void Check(const R& r) {
  if (!r.ok()) {
    std::cerr << r.message << '\n';
    std::abort();
  }
}
class Lifecycle : public ChunkLifecycle {
  uint64_t chunk_journal_sn = 0;
  Result Persist(uint64_t, ChunkState& state) override {
    state.chunk_journal_sn = ++chunk_journal_sn;
    return {};
  }
};
int main() {
  set_log_output_level(ALOG_ERROR);
  cpu_set_t all;
  if (sched_getaffinity(0, sizeof(all), &all)) return 2;
  int first = 0;
  while (!CPU_ISSET(first, &all)) ++first;
  cpu_set_t owner;
  CPU_ZERO(&owner);
  CPU_SET(first, &owner);
  if (sched_setaffinity(0, sizeof(owner), &owner)) return 2;
  cpu_set_t clients = all;
  if (CPU_COUNT(&clients) > 1) CPU_CLR(first, &clients);
  if (photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE)) return 2;
  {
    SpdkChunkOptions options;
    options.device_bytes = 192ULL << 20;
    options.chunk_bytes = 80ULL << 20;
    options.memory_mib = 512;
    PhotonSpdkChunkFS fs;
    Check(fs.Initialize(options));
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs, fs.LogicalCapacity());
    Lifecycle lifecycle;
    store.SetLifecycle(&lifecycle);
    std::string large(64U << 20, '\0'), small(4096, 's');
    for (size_t i = 0; i < large.size(); ++i) large[i] = static_cast<char>((i * 31 + i / 4096) % 251);
    Check(store.Create(1));
    Check(store.Create(2));
    kyte::v2::local::ChunkInfo a, b;
    Check(store.GetInfo(1, a));
    Check(store.GetInfo(2, b));
    Check(store.Append(1, a.unique_id, 0, large));
    Check(store.Append(2, b.unique_id, 0, small));
    PhotonChunkServer server(store);
    Check(server.Start());
    const auto port = server.port();
    std::atomic<bool> done{false}, large_done{false};
    uint64_t small_during_large = 0;
    uint64_t retries[2]{};
    std::vector<double> times[2];
    double elapsed = 0;
    std::thread harness([&] {
      if (pthread_setaffinity_np(pthread_self(), sizeof(clients), &clients)) std::abort();
      kytestore::ChunkSdk sdk;
      kytestore::ChunkSdkOptions config;
      config.port = port;
      config.timeout_us = 10000000;
      Check(sdk.Open(config));
      auto read = [&](unsigned index, uint64_t id, size_t bytes, std::string& output) {
        const auto until = Clock::now() + std::chrono::seconds(10);
        for (;;) {
          const auto result = sdk.ReadChunk(id, 0, bytes, output);
          if (result.code != KYTESTORE_BUSY || Clock::now() >= until) {
            Check(result);
            return;
          }
          ++retries[index];
          std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
      };
      std::barrier gate(3);
      const auto start = Clock::now();
      std::thread big([&] {
        gate.arrive_and_wait();
        std::string output;
        for (unsigned i = 0; i < 16; ++i) {
          const auto at = Clock::now();
          read(0, 1, large.size(), output);
          times[0].push_back(std::chrono::duration<double, std::micro>(Clock::now() - at).count());
          if (output != large) std::abort();
        }
        large_done = true;
      });
      std::thread tiny([&] {
        gate.arrive_and_wait();
        std::string output;
        while (!large_done || times[1].size() < 1000) {
          const auto at = Clock::now();
          read(1, 2, small.size(), output);
          times[1].push_back(std::chrono::duration<double, std::micro>(Clock::now() - at).count());
          if (output != small) std::abort();
          if (!large_done) ++small_during_large;
        }
      });
      gate.arrive_and_wait();
      big.join();
      tiny.join();
      elapsed = std::chrono::duration<double>(Clock::now() - start).count();
      sdk.Close();
      done = true;
    });
    while (!done) photon::thread_usleep(50);
    harness.join();
    if (!small_during_large) std::abort();
    std::cout << "payload_bytes,operations,p50_us,p99_us,small_during_large,elapsed_s,busy_retries\n";
    for (unsigned i = 0; i < 2; ++i) {
      auto& values = times[i];
      std::sort(values.begin(), values.end());
      std::cout << (i ? small.size() : large.size()) << ',' << values.size() << ',' << values[values.size() / 2] << ','
                << values[std::min(values.size() - 1, size_t(values.size() * .99))] << ',' << small_during_large << ','
                << elapsed << ',' << retries[i] << '\n';
    }
    server.Stop();
    Check(fs.Close());
  }
  photon::fini();
}
