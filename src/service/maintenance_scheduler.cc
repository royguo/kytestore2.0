#include "service/maintenance_scheduler.h"

#include <photon/io/fd-events.h>
#include <poll.h>
#include <pthread.h>
#include <sys/eventfd.h>
#include <sys/timerfd.h>

#include <algorithm>

#include "chunkserver/io_util.h"
#include "common/log.h"
#include "common/memory_budget.h"
#include "common/photon_memory.h"
#include "common/thread_placement.h"
#include "service/chunkserver_options.h"

namespace kyte::v2::local {
struct MaintenanceScheduler::Impl {
  struct Slot {
    uint64_t interval_us = 0;              // Desired interval in microseconds.
    uint64_t due_us = 0;                   // Next due time in monotonic microseconds.
    uint64_t requested_at_us = 0;          // Time the pending execution was requested in microseconds.
    Callback run;                          // Module-owned callback to dispatch.
    bool can_pause = false;                // Task can be paused by configuration.
    IoUtil::Fd timer;                      // Periodic timer descriptor.
    IoUtil::Fd wake;                       // Descriptor for explicit notifications.
    photon::join_handle* fiber = nullptr;  // Join handle of task's coroutine.
    bool Arm() {
      const auto us = interval_us;
      due_us = us ? kytestore::SystemUtil::MonotonicMicros() + us : UINT64_MAX;
      const itimerspec once{{0, 0}, {time_t(us / 1000000), long(us % 1000000) * 1000}};
      int rc;
      do {
        rc = ::timerfd_settime(timer.value, 0, &once, nullptr);
      } while (rc < 0 && errno == EINTR);
      return rc == 0;
    }
  };
  MaintenanceScheduler& owner;                              // Scheduler receiving task notifications.
  std::array<Slot, MaintenanceStats::kNames.size()> slots;  // Per-task timing and execution state.
  IoUtil::Fd stop_fd;                                       // Event descriptor used to request shutdown.
  kytestore::memory::Reservation stack;                     // Memory reservation for the timer thread stack.
  pthread_t timer_thread{};                                 // Timer thread dispatching maintenance.
  bool launched = false;                                    // Timer thread was successfully created.
  std::atomic<bool> stopping{false};                        // Stop requested for the scheduling loop.
  std::atomic<bool> ready{false};                           // Thread has reported initialization.
  std::atomic<bool> exited{false};                          // Scheduling thread has finished.
  std::atomic<int> system_error{0};                         // System error observed at startup or in the loop.

  explicit Impl(MaintenanceScheduler& scheduler) : owner(scheduler) {}
  static bool Signal(int fd) {
    int rc;
    do {
      rc = ::eventfd_write(fd, 1);
    } while (rc < 0 && errno == EINTR);
    return rc == 0 || errno == EAGAIN;
  }
  static bool Consume(int fd) {
    uint64_t count;
    ssize_t n;
    do {
      n = ::read(fd, &count, sizeof(count));
    } while (n < 0 && errno == EINTR);
    return n == sizeof(count);
  }
  void RunTimers() {
    const int placement = kytestore::ThreadPlacement::BindHelper("kyte-scheduler");
    if (placement) system_error.store(placement);
    ready.store(true, std::memory_order_release);
    std::array<pollfd, 1 + MaintenanceStats::kNames.size()> fds{};
    fds[0] = {stop_fd.value, POLLIN, 0};
    for (size_t i = 0; i < slots.size(); ++i) fds[i + 1] = {slots[i].timer.value, POLLIN, 0};
    while (!placement && !stopping.load(std::memory_order_relaxed)) {
      const int n = ::poll(fds.data(), fds.size(), -1);
      if (n < 0 && errno == EINTR) continue;
      if (n < 0) {
        system_error.store(errno);
        break;
      }
      if (fds[0].revents) break;
      for (size_t i = 0; i < slots.size(); ++i) {
        if (!fds[i + 1].revents) continue;
        if (!Consume(fds[i + 1].fd)) {
          if (errno == EAGAIN) continue;  // Owner rearmed after poll returned.
          system_error.store(errno);
          return;
        }
        if (!Signal(slots[i].wake.value)) {
          system_error.store(errno);
          return;
        }
      }
    }
  }
  void RunJob(size_t i) {
    auto& slot = slots[i];
    while (!stopping.load(std::memory_order_relaxed)) {
      if (photon::wait_for_fd_readable(slot.wake.value) < 0) {
        if (errno == EINTR) continue;
        system_error.store(errno);
        break;
      }
      if (stopping.load(std::memory_order_relaxed)) break;
      if (!Consume(slot.wake.value)) {
        if (errno == EAGAIN) continue;
        system_error.store(errno);
        break;
      }
      auto& stats = owner.stats_.tasks[i];
      const auto start = kytestore::SystemUtil::MonotonicMicros();
      const auto due = slot.requested_at_us ? std::min(slot.due_us, slot.requested_at_us) : slot.due_us;
      if (start < due) continue;  // Stale wake following an interval change or explicit run.
      slot.requested_at_us = 0;
      stats.last_delay_us = start - due;
      stats.started_at_us = start;
      ++stats.started;
      auto& result = owner.results_[i];
      try {
        result = slot.run(stopping);
      } catch (const std::bad_alloc&) {
        result = {Code::kOutOfMemory, {}};
      } catch (...) {
        result = {Code::kInternal, {}};
      }
      stats.last_duration_us = kytestore::SystemUtil::MonotonicMicros() - start;
      stats.started_at_us = 0;
      stats.last_code = result.code;
      stats.failures += !result.ok();
      stats.total_duration_us += stats.last_duration_us;
      const auto bucket = std::lower_bound(MaintenanceStats::kBoundsUs.begin(), MaintenanceStats::kBoundsUs.end(),
                                           stats.last_duration_us);
      ++stats.durations[size_t(bucket - MaintenanceStats::kBoundsUs.begin())];
      ++stats.completed;
      if (!result.ok())
        LOG_EVERY_N_SECONDS(ERROR, 5, "maintenance_failed task=%s code=%s detail=%s", MaintenanceStats::kNames[i],
                            kytestore::client::CodeName(result.code), result.message.c_str());
      if (!stopping.load(std::memory_order_relaxed) && !slot.Arm()) {
        system_error.store(errno);
        break;
      }
    }
  }
  Result Start() {
    if (!stack.Acquire(RuntimeDefaults::kSchedulerStackBytes, kytestore::memory::MemoryKind::Stack))
      return {Code::kOutOfMemory, {}};
    stop_fd.value = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (stop_fd.value < 0) return IoUtil::Error("open scheduler stop event");
    for (size_t i = 0; i < slots.size(); ++i) {
      auto& slot = slots[i];
      if (!slot.run) continue;
      slot.timer.value = ::timerfd_create(CLOCK_MONOTONIC, TFD_CLOEXEC | TFD_NONBLOCK);
      if (slot.timer.value < 0) return IoUtil::Error("open maintenance timer");
      slot.wake.value = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
      if (slot.wake.value < 0) return IoUtil::Error("open maintenance event");
      if (!slot.Arm()) return IoUtil::Error("arm maintenance timer");
      auto* fiber = PhotonMemory::Create([this, i] { RunJob(i); },
                                         RuntimeDefaults::MaintenanceFiberStack(PhotonMemory::StackBytes()));
      if (!fiber) return {Code::kOutOfMemory, {}};
      slot.fiber = photon::thread_enable_join(fiber);
    }
    const int rc = kytestore::ThreadPlacement::StartWithStack(
        timer_thread, RuntimeDefaults::kSchedulerStackBytes,
        [](void* arg) -> void* {
          auto* self = static_cast<Impl*>(arg);
          self->RunTimers();
          self->exited.store(true, std::memory_order_release);
          return nullptr;
        },
        this);
    if (rc) {
      errno = rc;
      return IoUtil::Error("start maintenance timer thread");
    }
    launched = true;
    while (!ready.load(std::memory_order_acquire)) photon::thread_usleep(100);
    const int error = system_error.load();
    if (error) {
      errno = error;
      return IoUtil::Error("initialize maintenance timer thread");
    }
    return {};
  }
  ~Impl() {
    stopping.store(true, std::memory_order_relaxed);
    if (launched) Signal(stop_fd.value);
    for (auto& slot : slots)
      if (slot.fiber) Signal(slot.wake.value);
    for (auto& slot : slots)
      if (slot.fiber) photon::thread_join(slot.fiber);
    if (launched) {
      while (!exited.load(std::memory_order_acquire)) photon::thread_usleep(100);
      ::pthread_join(timer_thread, nullptr);
    }
  }
};
MaintenanceScheduler::MaintenanceScheduler() = default;
MaintenanceScheduler::~MaintenanceScheduler() { Stop(); }
Result MaintenanceScheduler::Start(std::initializer_list<Job> jobs) {
  if (impl_) return {Code::kConflict, "maintenance scheduler already started"};
  try {
    auto impl = std::make_unique<Impl>(*this);
    stats_ = {};
    results_ = {};
    size_t enabled = 0;
    for (const auto& job : jobs) {
      if (!job.interval_us && !job.allow_notify_only) continue;
      const auto i = size_t(job.task);
      if (i >= impl->slots.size() || !job.run || impl->slots[i].run)
        return {Code::kInvalidArgument, "invalid or duplicate maintenance task"};
      stats_.tasks[i].interval_us = job.interval_us;
      impl->slots[i].interval_us = job.interval_us;
      impl->slots[i].can_pause = job.allow_notify_only;
      impl->slots[i].run = job.run;
      ++enabled;
    }
    if (!enabled) return {Code::kInvalidArgument, "no maintenance tasks enabled"};
    auto result = impl->Start();
    if (result.ok()) impl_ = std::move(impl);
    return result;
  } catch (const std::bad_alloc&) {
    return {Code::kOutOfMemory, {}};
  }
}
void MaintenanceScheduler::Stop() { impl_.reset(); }
void MaintenanceScheduler::Notify(MaintenanceTask task) noexcept {
  if (!impl_ || size_t(task) >= impl_->slots.size()) return;
  auto& slot = impl_->slots[size_t(task)];
  if (!slot.run || slot.requested_at_us) return;
  slot.requested_at_us = kytestore::SystemUtil::MonotonicMicros();
  if (!Impl::Signal(slot.wake.value)) impl_->system_error.store(errno);
}
Result MaintenanceScheduler::SetInterval(MaintenanceTask task, uint64_t us) {
  if (!impl_ || size_t(task) >= impl_->slots.size() || (!us && !impl_->slots[size_t(task)].can_pause) ||
      !impl_->slots[size_t(task)].run)
    return {Code::kInvalidArgument, "maintenance task disabled or invalid interval"};
  auto& slot = impl_->slots[size_t(task)];
  slot.interval_us = us;
  if (!slot.Arm()) {
    impl_->system_error.store(errno);
    return IoUtil::Error("reset maintenance timer");
  }
  stats_.tasks[size_t(task)].interval_us = us;
  return {};
}
int MaintenanceScheduler::SystemError() const noexcept { return impl_ ? impl_->system_error.load() : 0; }
}  // namespace kyte::v2::local
