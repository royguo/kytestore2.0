#include "physical_worker.h"

#include <algorithm>
#include <exception>
#include <semaphore>
#include <thread>

#ifdef KYTE_META_PHOTON
#include "../../client/cooperative_condition.h"
#endif

#include "kyte/meta/service_options.h"
#include "kytestore/log.h"
#include "work_claim.h"

namespace kyte::meta {
struct PhysicalWorker::Lane {
  PhysicalWorker* owner = nullptr;  // Scheduler that owns this lane and outlives its coroutine.
  std::vector<WorkResult> items;    // Exclusive to the executing lane until it publishes Complete.
  State state = State::Idle;        // Handoff state guarded by the owner's mutex.
#ifdef KYTE_META_PHOTON
  kytestore::client::CooperativeCondition issued;  // Wakes only this lane when a packet is ready or shutdown begins.
#else
  std::condition_variable issued;  // Native wait for embedded builds without the Photon client.
  std::thread thread;              // Bounded native executor for those builds.
#endif
};

// Transfer ownership of at most one page to a blocking SQL session. The coordinator continues to
// own every network lane, its per-disk limit and the claim cursor. Exceptional work stays in order.
class PhysicalWorker::SealReceipts {
 public:
  SealReceipts(PhysicalWorkQueue& queue, const Call& call) : queue_(queue), call_(call), thread_([this] { Run(); }) {}
  ~SealReceipts() {
    idle_.acquire();
    stopping_ = true;
    issued_.release();
    thread_.join();
  }
  bool Submit(std::vector<WorkResult>& page) {
    if (page.size() > ServiceOptions::kMaxWorkClaim ||
        !std::ranges::all_of(page, [](const WorkResult& r) { return r.executed.ok() && r.work.OrdinarySeal(); }))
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

PhysicalWorker::PhysicalWorker(PhysicalWorkQueue& queue, PhysicalExecutor& executor, Call call,
                               std::string_view instance, const ServiceOptions& options)
    : queue_(queue), executor_(executor), lease_us_(options.claim_lease_us), call_(call), instance_(instance) {
  if (!options.physical_max_inflight || options.physical_max_inflight > ServiceOptions::kMaxPhysicalInflight)
    throw std::invalid_argument("invalid physical in-flight limit");
  const unsigned max_inflight = options.PhysicalDepth();
  lanes_ = std::vector<Lane>(max_inflight);
  try {
#ifdef KYTE_META_PHOTON
    if (auto code = kytestore_io_pool_create(1, max_inflight, &scheduler_))
      throw std::runtime_error(kytestore_status_label(code));
    // Allocate stacks once. Wait for every fiber to register before a claim can be admitted.
    for (auto& lane : lanes_) {
      lane.owner = this;
      const auto code = kytestore_io_post(
          scheduler_, ServiceOptions::kPhysicalStackBytes,
          [](void* arg, bool started) {
            auto& slot = *static_cast<Lane*>(arg);
            auto& owner = *slot.owner;
            {
              std::lock_guard lock(owner.mutex_);
              owner.startup_failed_ |= !started;
              ++owner.started_;
              owner.completed_.notify_one();
            }
            if (started) owner.Execute(slot);
          },
          &lane);
      if (code) throw std::runtime_error(kytestore_status_label(code));
    }
    std::unique_lock lock(mutex_);
    completed_.wait(lock, [&] { return started_ == lanes_.size(); });
    if (startup_failed_) throw std::bad_alloc();
#else
    for (auto& lane : lanes_) lane.thread = std::thread(&PhysicalWorker::Execute, this, std::ref(lane));
#endif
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
  for (auto& lane : lanes_) lane.issued.notify_one();
#ifdef KYTE_META_PHOTON
  kytestore_io_pool_destroy(scheduler_);
#else
  for (auto& lane : lanes_)
    if (lane.thread.joinable()) lane.thread.join();
#endif
  executor_.SetInflight(0);
}
void PhysicalWorker::Execute(Lane& lane) {
  std::unique_lock lock(mutex_);
  for (;;) {
    lane.issued.wait(lock, [&] { return closing_ || lane.state == State::Issued; });
    if (closing_) return;
    lock.unlock();
    try {
      executor_.ExecuteBatch(call_, lane.items);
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
  SealReceipts receipts(queue_, call_);
  WorkClaimWindow window;
  std::vector<WorkResult> done;
  std::vector<ReplicaWork> claimed;
  // Buffer one claim page so a SQL round trip can serve disks across several lane turns.
  // Lanes blocked on one disk do not own any pending packets for other disks.
  constexpr auto kReceiptInterval = std::chrono::milliseconds(10);
  using Clock = std::chrono::steady_clock;
  std::vector<std::vector<WorkResult>> packets;
  size_t next = 0;
  auto grant_started = Clock::now();
  auto last_report = Clock::now();
  auto next_pressure_claim = Clock::time_point::min();
  auto pressure_until = Clock::time_point::min();
  constexpr auto kPressureInterval = std::chrono::milliseconds(ServiceOptions::kPressureClaimIntervalMs);
  done.reserve(ServiceOptions::kMaxWorkClaim);
  for (;;) {
    window.busy.clear();
    {
      std::lock_guard lock(mutex_);
      if (stopping) next = packets.size();
      const auto waited_us = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - grant_started).count());
      for (auto& lane : lanes_) {
        if (lane.state == State::Complete) {
          std::move(lane.items.begin(), lane.items.end(), std::back_inserter(done));
          lane.items.clear();
          lane.state = State::Idle;
        }
        // First-grant Seal batches share one generation. A reclaimed ticket always owns an individual packet.
        // Use elapsed time to avoid conversion overflow on large leases. An already issued RPC may still report.
        while (next < packets.size() && waited_us >= packets[next].front().work.ticket.claim_generation * lease_us_)
          ++next;
        if (lane.state == State::Idle && next < packets.size()) {
          lane.items.swap(packets[next++]);
          lane.state = State::Issued;
          lane.issued.notify_one();
        }
        if (lane.state == State::Issued) window.busy.push_back(lane.items.front().work.target.replica.target);
      }
      executor_.SetInflight(window.busy.size());
    }
    // Persist available proofs without waiting for a slow peer. Small, immediately ready waves share a transaction.
    const auto now = Clock::now();
    if (!done.empty() && ((next == packets.size() && window.busy.empty()) || stopping ||
                          done.size() >= ServiceOptions::kMaxWorkClaim || now - last_report >= kReceiptInterval)) {
      if (!receipts.Submit(done)) {
        receipts.Drain();
        std::span<WorkResult> pending(done);
        while (!pending.empty()) {
          auto page = pending.first(std::min<size_t>(pending.size(), ServiceOptions::kMaxWorkClaim));
          queue_.ReportResults(call_, page);
          pending = pending.subspan(page.size());
        }
        done.clear();
      }
      last_report = now;
    }
    const auto free = lanes_.size() - window.busy.size();
    if (stopping && free == lanes_.size()) {
      receipts.Drain();
      return;
    }
    // A checkout gap between adjacent SDK calls does not mean the foreground burst has drained.
    // While it lasts, retire evidence immediately and allow one bounded wave each interval.
    uint32_t limit = 0;
    if (!stopping && free && next == packets.size()) {
      if (queue_.YieldToForeground()) pressure_until = now + kPressureInterval;
      limit = WorkClaimWindow::ClaimLimit(free, now < pressure_until, now >= next_pressure_claim);
    }
    if (limit) {
      bool advanced = false;
      window.free_lanes = free;
      const auto begin = Clock::now();
      next_pressure_claim = begin + kPressureInterval;
      auto s = queue_.ClaimReady(call_, instance_, limit, claimed, advanced, &window);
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
        grant_started = begin;
        continue;
      } else if (advanced) {
        continue;
      }
    }
    std::unique_lock lock(mutex_);
    const auto wake = done.empty() ? Clock::now() + std::chrono::milliseconds(100) : last_report + kReceiptInterval;
    completed_.wait_until(lock, wake, [&] {
      return std::ranges::any_of(lanes_, [](const Lane& lane) { return lane.state == State::Complete; });
    });
  }
}
}  // namespace kyte::meta
