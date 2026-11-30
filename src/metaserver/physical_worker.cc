#include "physical_worker.h"

#include "kytestore/log.h"

namespace kyte::meta {
PhysicalWorker::PhysicalWorker(Service& service, Call call, std::string_view instance, unsigned lanes)
    : service_(service), call_(call), instance_(instance), lanes_(lanes) {
  if (!lanes || lanes > ServiceOptions::kMaxPhysicalWorkers)
    throw std::invalid_argument("invalid physical worker count");
  try {
    for (auto& lane : lanes_) lane.thread = std::thread(&PhysicalWorker::Execute, this, std::ref(lane));
  } catch (...) {
    Stop();
    throw;
  }
}
PhysicalWorker::~PhysicalWorker() { Stop(); }
void PhysicalWorker::Stop() {
  {
    std::lock_guard lock(mutex_);
    closing_ = true;
  }
  issued_.notify_all();
  for (auto& lane : lanes_)
    if (lane.thread.joinable()) lane.thread.join();
}
void PhysicalWorker::Execute(Lane& lane) {
  std::unique_lock lock(mutex_);
  for (;;) {
    issued_.wait(lock, [&] { return closing_ || lane.state == State::Issued; });
    if (closing_) return;
    lock.unlock();
    try {
      service_.ExecuteWork(call_, lane.item);
    } catch (const std::bad_alloc&) {
      lane.item.executed = {KYTESTORE_OUT_OF_MEMORY, {}};
    } catch (...) {
      lane.item.executed = {KYTESTORE_OUTCOME_UNKNOWN, {}};
    }
    lock.lock();
    lane.state = State::Complete;
    completed_.notify_one();
  }
}
void PhysicalWorker::Run(const std::atomic<bool>& stopping) {
  Service::ClaimWindow window;
  std::vector<Service::WorkResult> done;
  std::vector<ReplicaWork> claimed;
  done.reserve(lanes_.size());
  for (;;) {
    done.clear();
    window.busy.clear();
    {
      std::lock_guard lock(mutex_);
      for (auto& lane : lanes_) {
        if (lane.state == State::Complete) {
          done.push_back(std::move(lane.item));
          lane.state = State::Idle;
        } else if (lane.state == State::Issued) {
          window.busy.push_back(lane.item.work.target.replica.target);
        }
      }
    }
    // Harvest every available receipt before issuing more calls. No slow disk holds the transaction or the ready set.
    if (!done.empty()) service_.ReportResults(call_, done);
    const auto free = lanes_.size() - window.busy.size();
    if (stopping && free == lanes_.size()) return;
    bool advanced = false;
    if (!stopping && free) {
      auto s = service_.ClaimReady(call_, instance_, free, claimed, advanced, &window);
      if (!s.ok()) {
        advanced = false;
        LOG_EVERY_N_SECONDS(WARNING, 10, "MS physical claim code=%s detail=%s", kytestore_status_label(s.code),
                            s.message.c_str());
      }
      size_t i = 0;
      std::lock_guard lock(mutex_);
      for (auto& lane : lanes_) {
        if (i == claimed.size()) break;
        if (lane.state != State::Idle) continue;
        lane.item = {std::move(claimed[i++]), {}, {}};
        lane.state = State::Issued;
      }
      if (i) issued_.notify_all();
    }
    if (advanced) continue;
    std::unique_lock lock(mutex_);
    completed_.wait_for(lock, std::chrono::milliseconds(100), [&] {
      return std::ranges::any_of(lanes_, [](const Lane& lane) { return lane.state == State::Complete; });
    });
  }
}
}  // namespace kyte::meta
