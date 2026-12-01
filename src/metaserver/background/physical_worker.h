#pragma once
#include <condition_variable>
#include <mutex>

#include "kyte/meta/physical_work.h"

struct kytestore_io_pool;

namespace kyte::meta {
// One coordinator owns catalog transactions. Physical packets park independently on one Photon scheduler.
class PhysicalWorker {
 public:
  PhysicalWorker(PhysicalWorkQueue&, PhysicalExecutor&, Call, std::string_view instance, unsigned max_inflight,
                 uint64_t lease_us);
  ~PhysicalWorker();
  void Run(const std::atomic<bool>& stopping);

 private:
  enum class State { Idle, Issued, Complete };
  struct Lane;
  void Execute(Lane& lane);
  void Stop();
  PhysicalWorkQueue& queue_;
  PhysicalExecutor& executor_;
  const uint64_t lease_us_;
  const Call call_;
  const std::string instance_;
  std::vector<Lane> lanes_;
  std::mutex mutex_;
  std::condition_variable completed_;
  kytestore_io_pool* scheduler_ = nullptr;
  unsigned started_ = 0;
  bool startup_failed_ = false;
  bool closing_ = false;
};
}  // namespace kyte::meta
