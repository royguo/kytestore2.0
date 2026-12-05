#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <memory>
#include <queue>
#include <vector>

#include "service/admission.h"

struct Pending {
  kyte::AdmissionTicket ticket;  // Admission reservation held by this simulated request.
  uint64_t start = 0;            // Simulated request start time.
  uint64_t done = 0;             // Simulated completion time.
};
struct Earlier {
  bool operator()(const Pending* a, const Pending* b) const { return a->done > b->done; }
};
enum class Mode { Unlimited, Fixed64, FixedQps };
void RunSimulation(Mode mode) {
  bool controlled = mode == Mode::FixedQps;
  kyte::AdmissionConfig config;
  config.control.max_qps = 12000;
  kyte::AdmissionController admission(config);
  std::priority_queue<Pending*, std::vector<Pending*>, Earlier> pending;
  std::array<uint64_t, 16> worker_free{};
  std::vector<uint64_t> latencies;
  uint64_t accepted = 0, rejected = 0, peak = 0;
  uint64_t next_tick = 0;
  for (uint64_t now = 0; now < 30000000; now += 50) {
    while (!pending.empty() && pending.top()->done <= now) {
      Pending* p = pending.top();
      pending.pop();
      if (controlled) admission.Complete(&p->ticket, p->done);
      latencies.push_back(p->done - p->start);
      delete p;
    }
    if (now >= next_tick) {
      if (controlled) admission.Tick(now);
      next_tick = now + 10000;
    }
    Pending* p = new Pending;
    p->start = now;
    if ((mode == Mode::Fixed64 && pending.size() >= 64) ||
        (controlled && admission.TryAcquire(now, 4096, &p->ticket) != kyte::AdmissionDecision::Accepted)) {
      ++rejected;
      delete p;
      continue;
    }
    // An OPEN arrival stream: 20k/s, 16 service slots at 1ms then 4ms then 1ms.
    // This is a deterministic resource slowdown model, not an actual CPU/disk test.
    auto worker = std::min_element(worker_free.begin(), worker_free.end());
    uint64_t duration = now >= 10000000 && now < 20000000 ? 4000 : 1000;
    p->done = std::max(now, *worker) + duration;
    *worker = p->done;
    pending.push(p);
    ++accepted;
    peak = std::max<uint64_t>(peak, pending.size());
  }
  while (!pending.empty()) {
    Pending* p = pending.top();
    pending.pop();
    if (controlled) admission.Complete(&p->ticket, p->done);
    latencies.push_back(p->done - p->start);
    delete p;
  }
  std::sort(latencies.begin(), latencies.end());
  double sum = 0;
  for (auto v : latencies) sum += v;
  std::cout << (controlled              ? "qps12000"
                : mode == Mode::Fixed64 ? "fixed64"
                                        : "unlimited")
            << ",accepted=" << accepted << ",rejected=" << rejected << ",avg_us=" << sum / latencies.size()
            << ",p99_us=" << latencies[latencies.size() * 99 / 100] << ",peak_inflight=" << peak << '\n';
}
void HotPath() {
  kyte::AdmissionConfig config;
  config.control.max_qps = 1000000000;
  kyte::AdmissionController a(config);
  constexpr uint64_t count = 5000000;
  auto start = std::chrono::steady_clock::now();
  for (uint64_t i = 0; i < count; ++i) {
    kyte::AdmissionTicket ticket;
    if (a.TryAcquire(i * 10, 4096, &ticket) != kyte::AdmissionDecision::Accepted) std::abort();
    if (!a.Complete(&ticket, i * 10 + 1)) std::abort();
  }
  auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count();
  std::cout << "hot_path,iterations=" << count << ",ns_per_admit_complete=" << static_cast<double>(ns) / count << '\n';
}
int main() {
  RunSimulation(Mode::Unlimited);
  RunSimulation(Mode::Fixed64);
  RunSimulation(Mode::FixedQps);
  HotPath();
}
