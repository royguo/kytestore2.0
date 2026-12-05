#pragma once
#include <pthread.h>
#include <sched.h>

#include <span>
namespace kytestore {
// Configure once before worker construction; reset only after joining them.
// Library use defaults to inheriting the embedding application's affinity.
class ThreadPlacement {
 public:
  static void Configure(std::span<const unsigned> helpers) noexcept;
  static void Reset() noexcept;
  static int StartWithStack(pthread_t& thread, size_t bytes, void* (*entry)(void*), void* arg) noexcept;
  static int BindHelper(const char* name) noexcept;
  // EAL selects control-thread CPUs from the caller's allowed set minus its
  // lcore mapping. Expose helpers only during synchronous EAL initialization.
  class RuntimeScope {
   public:
    RuntimeScope() noexcept;
    ~RuntimeScope() { Restore(); }
    RuntimeScope(const RuntimeScope&) = delete;
    RuntimeScope& operator=(const RuntimeScope&) = delete;
    int error() const noexcept { return error_; }
    int Restore() noexcept;

   private:
    cpu_set_t original_{};
    bool changed_ = false;
    int error_ = 0;
  };

 private:
  static cpu_set_t helper_mask_;
  static bool enabled_;
};
}  // namespace kytestore
