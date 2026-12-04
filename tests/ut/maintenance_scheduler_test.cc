#include "kyte/maintenance_scheduler.h"

#include <photon/photon.h>
#include <photon/thread/thread.h>

#include <cassert>

#include "kytestore/system_util.h"

namespace kytestore::tests::maintenance_scheduler {
using namespace kyte::v2::local;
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
    const auto until = [](auto condition) {
      const auto limit = kytestore::SystemUtil::MonotonicMicros() + 2000000;
      while (!condition()) {
        assert(kytestore::SystemUtil::MonotonicMicros() < limit);
        photon::thread_usleep(100);
      }
    };
    assert(!scheduler.Start({{task, 1000, run}, {task, 1000, run}}).ok());
    assert(scheduler.Start({{task, 10000000, run}}).ok());
    assert(!scheduler.SetInterval(MaintenanceTask::ChunkMetaCheckpoint, 1000).ok());
    for (size_t i = 0; i < 20; ++i) scheduler.Notify(task);
    until([&] { return stats.started == 1; });
    assert(stats.started_at_us && !stats.completed);
    for (size_t i = 0; i < 20; ++i) scheduler.Notify(task);
    release = true;
    until([&] { return stats.completed >= 2; });
    assert(stats.completed == 2 && stats.failures == 1 && stats.last_code == Code::kOk);
    assert(scheduler.SetInterval(task, 1000).ok());
    until([&] { return stats.completed >= 3; });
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
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::maintenance_scheduler
