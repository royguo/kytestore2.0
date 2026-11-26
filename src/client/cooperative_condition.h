#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>

#include "sdk_runtime.h"

namespace kytestore::client {
// Waiters from ordinary application threads use the native condition. A task
// on a managed scheduler parks only its coroutine. Registration precedes the
// predicate lock release, including when the producer notifies on another CPU.
class CooperativeCondition {
  using Clock = std::chrono::steady_clock;
  struct Waiter {
    kytestore_io_context* context;  // Coroutine context to resume.
    Waiter* next;                   // Next waiting context in the list.
  };

 public:
  void notify_all() noexcept {
    std::lock_guard lock(waiters_mutex_);
    for (auto* w = waiters_; w; w = w->next) kytestore_io_wake(w->context);
    native_.notify_all();
  }
  void notify_one() noexcept { notify_all(); }
  template <class Predicate>
  void wait(std::unique_lock<std::mutex>& lock, Predicate predicate) {
    wait_until(lock, Clock::time_point::max(), predicate);
  }
  template <class Duration, class Predicate>
  bool wait_for(std::unique_lock<std::mutex>& lock, Duration timeout, Predicate predicate) {
    return wait_until(lock, Clock::now() + timeout, predicate);
  }
  template <class Predicate>
  bool wait_until(std::unique_lock<std::mutex>& lock, Clock::time_point end, Predicate predicate) {
    if (predicate()) return true;
    auto* context = kytestore_io_current();
    if (!context) {
      if (end == Clock::time_point::max()) {
        native_.wait(lock, predicate);
        return true;
      }
      return native_.wait_until(lock, end, predicate);
    }
    Waiter waiter{context, nullptr};
    {
      std::lock_guard list(waiters_mutex_);
      waiter.next = waiters_;
      waiters_ = &waiter;
    }
    while (!predicate()) {
      uint64_t us = UINT64_MAX;
      if (end != Clock::time_point::max()) {
        const auto left = std::chrono::ceil<std::chrono::microseconds>(end - Clock::now()).count();
        if (left <= 0) break;
        us = static_cast<uint64_t>(left);
      }
      lock.unlock();
      kytestore_io_park(context, us);
      lock.lock();
    }
    std::lock_guard list(waiters_mutex_);
    auto** link = &waiters_;
    while (*link != &waiter) link = &(*link)->next;
    *link = waiter.next;
    return predicate();
  }

 private:
  std::mutex waiters_mutex_;
  Waiter* waiters_ = nullptr;
  std::condition_variable native_;
};
}  // namespace kytestore::client
