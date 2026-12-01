#include <array>
#include <deque>
#include <thread>

#include "cooperative_condition.h"

namespace kytestore::client {
class NativeControlWorkers {
 public:
  struct Task {
    void (*run)(void*);             // Function executed by the control worker.
    void* argument;                 // Opaque function argument.
    CooperativeCondition finished;  // Notifies the submitting coroutine.
    bool done = false;              // The control operation completed.
  };
  NativeControlWorkers() {
    try {
      for (auto& thread : threads_) thread = std::thread(&NativeControlWorkers::Work, this);
    } catch (...) {
      Stop();
      throw;
    }
  }
  ~NativeControlWorkers() { Stop(); }
  kytestore_status_t Call(Task& task) {
    std::unique_lock lock(mutex_);
    if (queue_.size() >= 1024) return KYTESTORE_BUSY;
    queue_.push_back(&task);
    ready_.notify_one();
    task.finished.wait(lock, [&] { return task.done; });
    return KYTESTORE_OK;
  }

 private:
  void Stop() {
    {
      std::lock_guard lock(mutex_);
      stopping_ = true;
    }
    ready_.notify_all();
    for (auto& thread : threads_)
      if (thread.joinable()) thread.join();
  }
  void Work() {
    std::unique_lock lock(mutex_);
    for (;;) {
      ready_.wait(lock, [&] { return !queue_.empty() || stopping_; });
      if (queue_.empty()) return;
      auto* task = queue_.front();
      queue_.pop_front();
      lock.unlock();
      task->run(task->argument);
      lock.lock();
      task->done = true;
      task->finished.notify_all();
    }
  }
  std::mutex mutex_;
  std::condition_variable ready_;
  std::array<std::thread, 4> threads_;
  std::deque<Task*> queue_;
  bool stopping_ = false;
};
}  // namespace kytestore::client

kytestore_status_t kytestore_io_call_native(void (*run)(void*), void* arg) {
  using kytestore::client::NativeControlWorkers;
  if (!run) return KYTESTORE_INVALID_ARGUMENT;
  try {
    static NativeControlWorkers workers;
    NativeControlWorkers::Task task{run, arg};
    return workers.Call(task);
  } catch (const std::bad_alloc&) {
    return KYTESTORE_OUT_OF_MEMORY;
  } catch (const std::system_error&) {
    return KYTESTORE_UNAVAILABLE;
  }
}
