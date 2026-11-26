#include "kytestore/thread_placement.h"

#include <pthread.h>

#include <cerrno>
namespace kytestore {
cpu_set_t ThreadPlacement::helper_mask_{};
bool ThreadPlacement::enabled_ = false;
void ThreadPlacement::Configure(std::span<const unsigned> helpers) noexcept {
  CPU_ZERO(&helper_mask_);
  for (auto cpu : helpers) CPU_SET(cpu, &helper_mask_);
  enabled_ = !helpers.empty();
}
void ThreadPlacement::Reset() noexcept { enabled_ = false; }
int ThreadPlacement::StartWithStack(pthread_t& thread, size_t bytes, void* (*entry)(void*), void* arg) noexcept {
  pthread_attr_t attr;
  int rc = ::pthread_attr_init(&attr);
  if (rc) return rc;
  rc = ::pthread_attr_setstacksize(&attr, bytes);
  if (!rc) rc = ::pthread_create(&thread, &attr, entry, arg);
  ::pthread_attr_destroy(&attr);
  return rc;
}
int ThreadPlacement::BindHelper(const char* name) noexcept {
  if (!enabled_) return 0;
  if (::sched_setaffinity(0, sizeof(helper_mask_), &helper_mask_) != 0) return errno;
  return ::pthread_setname_np(::pthread_self(), name);
}
ThreadPlacement::RuntimeScope::RuntimeScope() noexcept {
  if (!enabled_) return;
  if (::sched_getaffinity(0, sizeof(original_), &original_) != 0) {
    error_ = errno;
    return;
  }
  cpu_set_t allowed{};
  CPU_OR(&allowed, &original_, &helper_mask_);
  if (::sched_setaffinity(0, sizeof(allowed), &allowed) != 0) {
    error_ = errno;
    return;
  }
  changed_ = true;
}
int ThreadPlacement::RuntimeScope::Restore() noexcept {
  if (!changed_) return 0;
  if (::sched_setaffinity(0, sizeof(original_), &original_) != 0) return errno;
  changed_ = false;
  return 0;
}
}  // namespace kytestore
