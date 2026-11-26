#pragma once
#include <atomic>
#include <functional>
#include <initializer_list>
#include <memory>

#include "kyte/maintenance_types.h"

namespace kyte::v2::local {
// Start and Stop run on the host control fiber. Snapshots and all job callbacks are owner-local.
// The native thread only delivers deadlines. Each job is rearmed on completion.
class MaintenanceScheduler {
 public:
  using Callback = std::function<Result(const std::atomic<bool>& stopping)>;
  struct Job {
    MaintenanceTask task;
    uint64_t interval_us;
    Callback run;
    bool allow_notify_only = false;
  };
  MaintenanceScheduler();
  ~MaintenanceScheduler();
  MaintenanceScheduler(const MaintenanceScheduler&) = delete;
  MaintenanceScheduler& operator=(const MaintenanceScheduler&) = delete;
  Result Start(std::initializer_list<Job> jobs);
  void Stop();
  void Notify(MaintenanceTask task) noexcept;
  Result SetInterval(MaintenanceTask task, uint64_t interval_us);
  const MaintenanceStats& Stats() const noexcept { return stats_; }
  const Result& LastResult(MaintenanceTask task) const { return results_[size_t(task)]; }
  int SystemError() const noexcept;

 private:
  struct Impl;
  MaintenanceStats stats_;
  std::array<Result, MaintenanceStats::kNames.size()> results_;
  std::unique_ptr<Impl> impl_;
};
}  // namespace kyte::v2::local
