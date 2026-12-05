#include "service/maintenance_scheduler.h"

#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <cassert>
#include <stdexcept>

#include "common/memory_budget.h"
#include "common/system_util.h"

namespace kytestore::tests::maintenance_scheduler {
using namespace kyte::v2::local;
template <class Condition>
static void Until(Condition condition) {
  const auto limit = kytestore::SystemUtil::MonotonicMicros() + 5'000'000;
  while (!condition()) {
    assert(kytestore::SystemUtil::MonotonicMicros() < limit);
    photon::thread_usleep(100);
  }
}

static void StopDuringCallback() {
  constexpr auto task = MaintenanceTask::Recovery;
  MaintenanceScheduler scheduler;
  const auto& stats = scheduler.Stats().tasks[size_t(task)];
  const auto baseline = memory::GetBudgetSnapshot();
  unsigned attempts = 0;
  auto run = [&](const std::atomic<bool>& stopping) -> Result {
    switch (++attempts) {
      case 1:
        throw std::bad_alloc();
      case 2:
        throw std::runtime_error("injected maintenance error");
      default:
        Until([&] { return stopping.load(); });
        return {Code::kCancelled, {}};
    }
  };
  // Leave enough heap for constructing the scheduler, but not its native thread stack.
  assert(memory::SetBudgetLimit(baseline.used + (128U << 10)));
  const auto refused = scheduler.Start({{task, 0, run, true}});
  assert(memory::SetBudgetLimit(baseline.limit));
  assert(refused.code == Code::kOutOfMemory && !attempts);
  assert(memory::GetBudgetSnapshot().stacks == baseline.stacks);

  assert(scheduler.Start({{task, 0, run, true}}).ok());
  for (const auto expected : {Code::kOutOfMemory, Code::kInternal}) {
    const auto next = stats.completed + 1;
    scheduler.Notify(task);
    Until([&] { return stats.completed == next; });
    assert(stats.failures == next && scheduler.LastResult(task).code == expected);
  }
  scheduler.Notify(task);
  Until([&] { return attempts == 3; });
  scheduler.Notify(task);  // Queue another wake while the third callback holds the owner fiber.
  scheduler.Stop();
  assert(attempts == 3 && stats.completed == 3 && stats.failures == 3 && stats.last_code == Code::kCancelled);
  assert(memory::GetBudgetSnapshot().stacks == baseline.stacks);
  scheduler.Stop();
  assert(scheduler.SetInterval(task, 1).code == Code::kInvalidArgument);
  assert(scheduler.Start({{task, 0, [](const auto&) -> Result { return {}; }, true}}).ok());
  scheduler.Notify(task);
  Until([&] { return stats.completed == 1; });
  assert(!stats.failures && stats.last_code == Code::kOk);
  scheduler.Stop();
  assert(memory::GetBudgetSnapshot().stacks == baseline.stacks);
}

int Entry(int, char**) {
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  {
    MaintenanceScheduler scheduler;
    constexpr auto task = MaintenanceTask::Recovery;
    const auto& stats = scheduler.Stats().tasks[size_t(task)];
    bool release = false;
    const auto run = [&](const std::atomic<bool>& stopping) -> Result {
      if (stats.started > 1) return {};
      while (!release && !stopping.load()) photon::thread_usleep(100);
      return {Code::kIoTimeout, {}};
    };
    assert(!scheduler.Start({{task, 1000, run}, {task, 1000, run}}).ok());
    assert(scheduler.Start({{task, 10000000, run}}).ok());
    assert(!scheduler.SetInterval(MaintenanceTask::ChunkMetaCheckpoint, 1000).ok());
    for (size_t i = 0; i < 20; ++i) scheduler.Notify(task);
    Until([&] { return stats.started == 1; });
    assert(stats.started_at_us && !stats.completed);
    for (size_t i = 0; i < 20; ++i) scheduler.Notify(task);
    release = true;
    Until([&] { return stats.completed >= 2; });
    assert(stats.completed == 2 && stats.failures == 1 && stats.last_code == Code::kOk);
    assert(scheduler.SetInterval(task, 1000).ok());
    Until([&] { return stats.completed >= 3; });
    assert(scheduler.SetInterval(task, 10000000).ok());
    const auto count = stats.completed;
    photon::thread_usleep(5000);
    assert(stats.completed == count && !stats.started_at_us);
    uint64_t total = 0;
    for (auto bucket : stats.durations) total += bucket;
    assert(total == count && !scheduler.SystemError());
    scheduler.Stop();
    scheduler.Notify(task);
  }
  StopDuringCallback();
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::maintenance_scheduler
