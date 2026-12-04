#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string_view>
#include <thread>
#include <vector>

#include "../../src/client/chunk_rpc_queue.h"

namespace kytestore::bench {
struct Request {
  uint64_t id;                                  // Chunk assigned in this simulation.
  uint64_t offset;                              // Byte position within that Chunk.
  size_t length;                                // Transfer length in bytes.
  uint64_t deadline;                            // Absolute simulated dispatch turn.
  client::ChunkRpcQueue<Request>::Link link{};  // Borrowed by the scheduler.
};
// Simulate the serialized transitions behind the per-disk bridge. This measures queue cost without RPC latency.
static void Run(size_t depth, size_t chunks, bool mixed) {
  constexpr size_t rounds = 1000000;
  client::ChunkRpcQueue<Request> queue;
  std::vector<Request> requests(depth);
  std::array<uint64_t, 1024> offsets{};
  std::array<Request*, 64> batch{};
  size_t admitted = 0, completed = 0, expired = 0, groups = 0;
  const auto enqueue = [&](Request& r) {
    const size_t i = admitted++;
    const size_t id = mixed && i % 16 ? 0 : i % chunks;
    r = {id, offsets[id], 4096, mixed && i % 29 == 0 ? i : UINT64_MAX};
    offsets[id] += mixed && i % 4 ? 8192 : 4096;
    queue.Push(r, mixed && i % 5 == 0);
  };
  const auto start = std::chrono::steady_clock::now();
  for (auto& r : requests) enqueue(r);
  while (completed < rounds) {
    auto n = queue.Take(
        uint64_t(admitted), batch, [](const auto&, const auto&, size_t) { return true; },
        [&](Request& r) {
          ++expired;
          ++completed;
          if (admitted < rounds) enqueue(r);
        });
    if (!n) continue;
    ++groups;
    completed += n;
    if (batch[0]->link.write) queue.FinishWrite(batch[0]->id);
    for (size_t j = 0; j < n && admitted < rounds; ++j) enqueue(*batch[j]);
  }
  const double nanos = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count();
  std::printf("%zu,%zu,%s,%zu,%zu,%zu,%.1f\n", depth, chunks, mixed ? "mixed" : "adjacent", completed, groups, expired,
              nanos / completed);
}
// Exercise the same producer/owner boundary as ClientCore. Queue depth bounds memory and backpressure,
// while per-request storage lives through completion on the consumer.
static void Concurrent(size_t producers, size_t depth) {
  constexpr size_t total = 100000;
  using Clock = std::chrono::steady_clock;
  client::ChunkRpcQueue<Request> queue;
  std::mutex mutex;
  std::condition_variable ready, space;
  std::vector<Request> records(total);
  std::vector<Clock::time_point> entered(total);
  std::vector<double> latency(total);
  std::array<Request*, 64> batch;
  std::vector<std::thread> threads;
  const auto start = Clock::now();
  for (size_t p = 0; p < producers; ++p)
    threads.emplace_back([&, p] {
      for (size_t i = p; i < total; i += producers) {
        auto& r = records[i];
        r = {i % 5 ? 0 : i % 63 + 1, (i % 128) * 4096, 4096, UINT64_MAX};
        std::unique_lock lock(mutex);
        space.wait(lock, [&] { return queue.Size() < depth; });
        const bool wake = !queue.Size();
        entered[i] = Clock::now();
        queue.Push(r, i % 7 == 0);
        if (wake) ready.notify_one();
      }
    });
  for (size_t done = 0; done < total;) {
    std::unique_lock lock(mutex);
    ready.wait(lock, [&] { return queue.Size() != 0; });
    const auto n = queue.Take(
        uint64_t{0}, batch, [](const auto&, const auto&, size_t) { return true; }, [](auto&) { std::abort(); });
    if (!n) std::abort();
    if (batch[0]->link.write) queue.FinishWrite(batch[0]->id);
    const auto now = Clock::now();
    for (auto* r : std::span(batch).first(n)) {
      const size_t index = r - records.data();
      latency[index] = std::chrono::duration<double, std::micro>(now - entered[index]).count();
    }
    done += n;
    lock.unlock();
    if (n == 1)
      space.notify_one();
    else
      space.notify_all();
  }
  for (auto& t : threads) t.join();
  const auto seconds = std::chrono::duration<double>(Clock::now() - start).count();
  std::sort(latency.begin(), latency.end());
  std::printf("%zu,%zu,%zu,%.0f,%.2f,%.2f\n", producers, depth, total, total / seconds, latency[total / 2],
              latency[total * 99 / 100]);
}
}  // namespace kytestore::bench
int main(int argc, char** argv) {
  if (argc == 2 && std::string_view(argv[1]) == "--concurrent") {
    std::puts("producers,queue_depth,requests,operations_s,queue_p50_us,queue_p99_us");
    for (size_t p : {1, 8, 16})
      for (size_t depth : {64, 1024}) kytestore::bench::Concurrent(p, depth);
    return 0;
  }
  if (argc != 1) return 2;
  std::puts("queue_depth,chunks,workload,requests,dispatches,expired,ns_per_request");
  for (size_t depth : {1, 64, 1024})
    for (size_t chunks : {1, 64, 1024})
      for (bool mixed : {false, true}) kytestore::bench::Run(depth, chunks, mixed);
}
