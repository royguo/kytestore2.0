#pragma once
#include <condition_variable>
#include <mutex>
#include <thread>

#include "kyte/meta/service.h"

namespace kyte::meta {
// One coordinator owns catalog transactions. Fixed lanes own blocking control calls; the Chunk Client owns network I/O.
class PhysicalWorker {
 public:
  PhysicalWorker(Service& service, Call call, std::string_view instance, unsigned lanes);
  ~PhysicalWorker();
  void Run(const std::atomic<bool>& stopping);

 private:
  enum class State { Idle, Issued, Complete };
  struct Lane {
    std::vector<Service::WorkResult> items;  // Exclusive to the executing lane until it publishes Complete.
    State state = State::Idle;               // Handoff state guarded by the worker mutex.
    std::thread thread;                      // Persistent caller for blocking RS or CS operations.
  };
  void Execute(Lane& lane);
  void Stop();
  Service& service_;
  const Call call_;
  const std::string instance_;
  std::vector<Lane> lanes_;
  std::mutex mutex_;
  std::condition_variable issued_, completed_;
  bool closing_ = false;
};
}  // namespace kyte::meta
