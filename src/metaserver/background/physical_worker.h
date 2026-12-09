#pragma once
#include <condition_variable>
#include <mutex>

#include "metaserver/physical_work.h"
#include "physical_admission.h"

struct kytestore_io_pool;

namespace kyte::meta {
struct ServiceOptions;
// One MS dispatches physical RPCs through a shared pool. SQL coordinators own disjoint Group buckets and lane sets.
class PhysicalWorker {
 public:
  PhysicalWorker(PhysicalWorkQueue&, PhysicalExecutor&, Call, std::string_view instance, const ServiceOptions&);
  ~PhysicalWorker();
  void Run(const std::atomic<bool>& stopping);

 private:
  enum class State { Idle, Issued, Complete };
  struct Lane;
  std::span<Lane> Lanes(unsigned id);
  void RunClaims(unsigned id, const std::atomic<bool>& stopping, const std::atomic<bool>& failed);
  void Execute(Lane& lane);
  void Stop();
  PhysicalWorkQueue& queue_;
  PhysicalExecutor& executor_;
  const uint64_t lease_us_;
  const Call call_;
  const std::string instance_;
  const unsigned claim_workers_;
  PhysicalAdmission admission_;
  std::unique_ptr<std::condition_variable[]> completions_;
  std::vector<Lane> lanes_;
  unsigned inflight_ = 0;  // Total issued across all coordinators, guarded by mutex_.
  std::mutex mutex_;
  std::condition_variable completed_;
  kytestore_io_pool* scheduler_ = nullptr;
  unsigned started_ = 0;
  bool startup_failed_ = false;
  bool closing_ = false;
};
}  // namespace kyte::meta
