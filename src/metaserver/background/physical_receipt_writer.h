#pragma once

#include <algorithm>
#include <exception>
#include <semaphore>
#include <thread>

#include "metaserver/physical_work.h"
#include "metaserver/service_options.h"

namespace kyte::meta {
// Transfer ownership of at most one page to a blocking SQL session. The coordinator can claim another page for its
// Groups. Exceptional proofs wait for the prior ordinary commit before taking the individual validation path.
class PhysicalReceiptWriter {
 public:
  PhysicalReceiptWriter(PhysicalWorkQueue& queue, const Call& call)
      : queue_(queue), call_(call), thread_([this] { Run(); }) {}
  ~PhysicalReceiptWriter() {
    idle_.acquire();
    stopping_ = true;
    issued_.release();
    thread_.join();
  }
  bool Submit(std::vector<WorkResult>& page) {
    if (page.size() > ServiceOptions::kMaxWorkClaim ||
        !std::ranges::all_of(page, [](const WorkResult& r) { return r.executed.ok() && r.work.FinalizesUnit(); }))
      return false;
    WaitForIdle();
    batch_.swap(page);
    issued_.release();
    return true;
  }
  void Drain() {
    WaitForIdle();
    idle_.release();
  }

 private:
  void WaitForIdle() {
    idle_.acquire();
    if (!failure_) return;
    // The caller unwinds through the destructor, which still needs to acquire the slot to stop the writer.
    idle_.release();
    std::rethrow_exception(failure_);
  }
  void Run() noexcept {
    for (;;) {
      issued_.acquire();
      if (stopping_) return;
      try {
        queue_.ReportResults(call_, batch_);
      } catch (...) {
        failure_ = std::current_exception();
      }
      batch_.clear();
      idle_.release();
    }
  }
  PhysicalWorkQueue& queue_;
  const Call call_;
  std::vector<WorkResult> batch_;
  std::exception_ptr failure_;
  bool stopping_ = false;
  std::binary_semaphore idle_{1};
  std::binary_semaphore issued_{0};
  std::thread thread_;
};
}  // namespace kyte::meta
