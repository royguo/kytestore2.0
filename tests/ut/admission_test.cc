#include "kyte/admission.h"
#include <cassert>
#include <iostream>
#include <deque>
namespace kytestore::tests::admission {

using namespace kyte;

void DefaultsAndValidation() {
  AdmissionConfig c;
  assert(c.max_qps == 200000);
  assert(AdmissionController::ValidateConfig(c));
  c = {}; c.max_qps = 0; assert(!AdmissionController::ValidateConfig(c));
  c = {}; c.sample_window_us = 9999; assert(!AdmissionController::ValidateConfig(c));
}
void InstantSafetyAndTickets() {
  AdmissionConfig c; c.max_inflight = 2; c.max_inflight_bytes = 100;
  AdmissionController a(c);
  AdmissionTicket x, y, z;
  assert(a.TryAcquire(0, 80, &x) == AdmissionDecision::Accepted);
  assert(a.TryAcquire(0, 21, &y) == AdmissionDecision::MemoryLimited);
  assert(a.TryAcquire(0, 20, &y) == AdmissionDecision::Accepted);
  assert(a.TryAcquire(0, 0, &z) == AdmissionDecision::InflightLimited);
  assert(a.TryAcquire(0, 0, &x) == AdmissionDecision::Invalid);
  c.max_inflight_bytes = 1; c.max_inflight = 1;
  assert(a.UpdateConfig(c, 1));
  assert(a.snapshot().inflight == 2 && a.snapshot().inflight_bytes == 100);
  assert(a.Complete(&x, 2)); assert(!a.Complete(&x, 2));
  assert(a.Complete(&y, 3));
  assert(a.snapshot().inflight == 0 && a.snapshot().inflight_bytes == 0);
  assert(a.TryAcquire(4, 1, &z) == AdmissionDecision::Accepted);
  assert(!a.Complete(&z, 3)); assert(a.Complete(&z, 5, false));
  assert(a.snapshot().failed == 1);
}
void SlowRequestAndRateLimit() {
  AdmissionConfig config;
  config.max_qps = 1000;
  AdmissionController controller(config);
  AdmissionTicket slow, other, excess;
  assert(controller.TryAcquire(0, 1, &slow) == AdmissionDecision::Accepted);
  assert(controller.TryAcquire(0, 1, &other) == AdmissionDecision::RateLimited);
  assert(controller.UpdateConfig(config, 0));
  assert(controller.TryAcquire(0, 1, &other) == AdmissionDecision::RateLimited);
  assert(controller.TryAcquire(50001, 1, &other) == AdmissionDecision::Accepted);
  assert(controller.snapshot().oldest_age_us == 50001);
  assert(controller.TryAcquire(50001, 1, &excess) == AdmissionDecision::RateLimited);
  assert(controller.Complete(&other, 50002));
  assert(controller.Complete(&slow, 50003));
  assert(controller.snapshot().oldest_age_us == 0);
}

void ObservationsDoNotReduceCapacity() {
  AdmissionConfig config;
  config.max_inflight = 128;
  AdmissionController controller(config);
  AdmissionTicket slow;
  assert(controller.TryAcquire(0, 1, &slow) == AdmissionDecision::Accepted);
  uint64_t now = 1;
  for (size_t i = 0; i < 100; ++i) {
    AdmissionTicket ticket;
    assert(controller.TryAcquire(now, 1, &ticket) == AdmissionDecision::Accepted);
    now += i % 10 == 0 ? 200000 : 1000;
    assert(controller.Complete(&ticket, now, i % 2 == 0));
  }
  controller.Tick(4000000);
  auto stats = controller.snapshot();
  assert(stats.failed == 50 && stats.samples == 50 && stats.avg_us > 10000);
  assert(stats.jitter_ratio > 1 && stats.variance_us2 > 0 && stats.oldest_age_us == 4000000);
  AdmissionTicket tickets[127], excess;
  for (auto& ticket : tickets)
    assert(controller.TryAcquire(4000000, 1, &ticket) == AdmissionDecision::Accepted);
  assert(controller.TryAcquire(4000000, 1, &excess) == AdmissionDecision::InflightLimited);
  assert(controller.Complete(&slow, 4000001));
  for (auto& ticket : tickets) assert(controller.Complete(&ticket, 4000001, AdmissionOutcome::Neutral));
  controller.Tick(5000000);
  assert(controller.snapshot().samples == 51 && controller.snapshot().neutral == 127);
  config.sample_window_us = 2000000;
  assert(controller.UpdateConfig(config, 5000000));
  assert(controller.snapshot().samples == 0 && controller.snapshot().failed == 50);
  AdmissionTicket ticket;
  assert(controller.TryAcquire(5000000, 1, &ticket) == AdmissionDecision::Accepted);
  assert(controller.Complete(&ticket, 5000123));
  controller.Tick(5200000);
  assert(controller.snapshot().p99_us == 123);
  controller.Tick(7000000);
  assert(controller.snapshot().samples == 1);
  controller.Tick(7200000);
  assert(controller.snapshot().samples == 0);
  controller.Tick(10000000);
  assert(controller.snapshot().samples == 0);
}
void RollingRateCeiling() {
  for (uint64_t rate : {1ULL, 3ULL, 1000ULL, 1001ULL, 200000ULL}) {
    AdmissionConfig c; c.max_qps = rate;
    AdmissionController a(c);
    std::deque<uint64_t> accepted;
    for (uint64_t now = 0; now < 2200000; now += 1) {
      while (!accepted.empty() && now - accepted.front() >= 1000000) accepted.pop_front();
      AdmissionTicket t;
      if (a.TryAcquire(now, 0, &t) == AdmissionDecision::Accepted) {
        accepted.push_back(now);
        assert(accepted.size() <= rate);
        assert(a.Complete(&t, now));
      }
    }
  }
  AdmissionConfig c; c.max_qps = 200000;
  AdmissionController a(c);
  AdmissionTicket t;
  assert(a.TryAcquire(0, 0, &t) == AdmissionDecision::Accepted);
  assert(a.Complete(&t, 0));
  c.max_qps = 1; assert(a.UpdateConfig(c, 10));
  assert(a.TryAcquire(999999, 0, &t) == AdmissionDecision::RateLimited);
  assert(a.TryAcquire(1000010, 0, &t) == AdmissionDecision::Accepted);
  assert(a.Complete(&t, 1000010));
}
int Entry(int, char**) {
  DefaultsAndValidation(); InstantSafetyAndTickets(); SlowRequestAndRateLimit();
  ObservationsDoNotReduceCapacity(); RollingRateCeiling();
  std::cout << "admission tests passed\n";
  return 0;
}
}  // namespace kytestore::tests
