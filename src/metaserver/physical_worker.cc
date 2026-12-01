#include "physical_worker.h"

#include "kytestore/log.h"
#include "work_claim.h"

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
      service_.ExecuteBatch(call_, lane.items);
    } catch (const std::bad_alloc&) {
      for (auto& item : lane.items) item.executed = {KYTESTORE_OUT_OF_MEMORY, {}};
    } catch (...) {
      for (auto& item : lane.items) item.executed = {KYTESTORE_OUTCOME_UNKNOWN, {}};
    }
    lock.lock();
    lane.state = State::Complete;
    completed_.notify_one();
  }
}
void PhysicalWorker::Run(const std::atomic<bool>& stopping) {
  WorkClaimWindow window;
  std::vector<Service::WorkResult> done;
  std::vector<ReplicaWork> claimed;
  // Buffer one claim page so a SQL round trip can serve disks across several lane turns.
  // Lanes blocked on one disk do not own any pending packets for other disks.
  constexpr auto kReceiptInterval = std::chrono::milliseconds(10);
  using Clock = std::chrono::steady_clock;
  std::vector<std::vector<Service::WorkResult>> packets;
  size_t next = 0;
  auto dispatch_until = Clock::time_point::min();
  auto last_report = Clock::now();
  done.reserve(ServiceOptions::kMaxWorkClaim);
  for (;;) {
    window.busy.clear();
    {
      std::lock_guard lock(mutex_);
      if (stopping || Clock::now() >= dispatch_until) next = packets.size();
      bool issued = false;
      for (auto& lane : lanes_) {
        if (lane.state == State::Complete) {
          std::move(lane.items.begin(), lane.items.end(), std::back_inserter(done));
          lane.items.clear();
          lane.state = State::Idle;
        }
        if (lane.state == State::Idle && next < packets.size()) {
          lane.items.swap(packets[next++]);
          lane.state = State::Issued;
          issued = true;
        }
        if (lane.state == State::Issued) window.busy.push_back(lane.items.front().work.target.replica.target);
      }
      if (issued) issued_.notify_all();
    }
    // Persist available proofs without waiting for a slow peer. Small, immediately ready waves share a transaction.
    const auto now = Clock::now();
    if (!done.empty() && (next == packets.size() || done.size() >= ServiceOptions::kMaxWorkClaim ||
                          now - last_report >= kReceiptInterval)) {
      service_.ReportResults(call_, done);
      done.clear();
      last_report = now;
    }
    const auto free = lanes_.size() - window.busy.size();
    if (stopping && free == lanes_.size()) return;
    if (!stopping && free && next == packets.size()) {
      bool advanced = false;
      window.free_lanes = free;
      const auto begin = Clock::now();
      auto s = service_.ClaimReady(call_, instance_, ServiceOptions::kMaxWorkClaim, claimed, advanced, &window);
      if (!s.ok()) {
        LOG_EVERY_N_SECONDS(WARNING, 10, "MS physical claim code=%s detail=%s", kytestore_status_label(s.code),
                            s.message.c_str());
      } else if (!claimed.empty()) {
        packets.clear();
        packets.resize(window.packets.size());
        for (size_t i = 0; i < packets.size(); ++i) packets[i].reserve(window.packets[i].entries);
        for (size_t i = 0; i < claimed.size(); ++i)
          packets[window.assignment[i]].push_back({std::move(claimed[i]), {}, {}});
        next = 0;
        // Bound local waiting by the metastore claim lease, even if every execution lane hangs.
        dispatch_until = begin + std::chrono::microseconds(service_.options_.claim_lease_us);
        continue;
      } else if (advanced) {
        continue;
      }
    }
    std::unique_lock lock(mutex_);
    completed_.wait_for(lock, std::chrono::milliseconds(100), [&] {
      return std::ranges::any_of(lanes_, [](const Lane& lane) { return lane.state == State::Complete; });
    });
  }
}
}  // namespace kyte::meta
