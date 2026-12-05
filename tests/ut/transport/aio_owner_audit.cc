// Test-only linker wrappers. Never linked into the server or benchmarks.
#include <libaio.h>
#include <photon/thread/thread.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <cassert>
#include <cstdint>
#include <iostream>
#include <map>
#include <memory>

#include "ut/common/aio_queue_mock.h"
#include "ut/common/file_io_mock.h"

namespace kytestore::tests::aio_owner_audit {
struct Submission {
  long tid;               // OS thread that submitted the request.
  photon::thread* fiber;  // Photon coroutine that submitted the request.
  void* data;             // Buffer passed through submission.
};
static std::map<iocb*, Submission> pending;
static long owner = 0;
static std::uint64_t submitted = 0, reaped = 0, returned = 0, cq_calls = 0;
static std::uint64_t distinct_cq_fiber = 0, initial_switches = 0;
static rusage initial_usage{};
static void CheckOwner() { assert(owner != 0 && ::syscall(SYS_gettid) == owner); }
static void CheckReturn(photon::thread* fiber) {
  CheckOwner();
  assert(photon::CURRENT == fiber);
  ++returned;
}
extern "C" int __real_io_submit(io_context_t, long, iocb**);
extern "C" int __real_io_getevents(io_context_t, long, long, io_event*, timespec*);
extern "C" ssize_t __real_libaio_pread(int, void*, size_t, off_t);
extern "C" ssize_t __real_libaio_pwrite(int, const void*, size_t, off_t);
// SPDK creates and destroys the image queues on its RTC owner. Native runs bypass this registry.
static thread_local std::map<io_context_t, std::unique_ptr<file_io_mock::Queue>> queues;
extern "C" int __real_io_setup(int, io_context_t*);
extern "C" int __real_io_destroy(io_context_t);
extern "C" int __wrap_io_setup(int capacity, io_context_t* context) {
  if (!file_io_mock::enabled) return __real_io_setup(capacity, context);
  assert(capacity > 0 && context && !*context);
  auto q = std::make_unique<file_io_mock::Queue>(capacity);
  *context = q->context();
  queues.emplace(*context, std::move(q));
  return 0;
}
extern "C" int __wrap_io_destroy(io_context_t context) {
  if (!file_io_mock::enabled) return __real_io_destroy(context);
  assert(queues.at(context)->empty());
  queues.erase(context);
  return 0;
}
extern "C" int __wrap_io_submit(io_context_t context, long count, iocb** requests) {
  if (file_io_mock::enabled) return queues.at(context)->Submit(count, requests);
  if (!owner) return __real_io_submit(context, count, requests);
  CheckOwner();
  const int result = __real_io_submit(context, count, requests);
  for (int i = 0; i < result; ++i) {
    assert(requests[i]->data == photon::CURRENT);
    const bool inserted = pending.emplace(requests[i], Submission{owner, photon::CURRENT, requests[i]->data}).second;
    assert(inserted);
    ++submitted;
  }
  return result;
}
extern "C" int __wrap_io_getevents(io_context_t context, long min_count, long count, io_event* events,
                                   timespec* timeout) {
  if (file_io_mock::enabled) return queues.at(context)->Poll(min_count, count, events);
  if (!owner) return __real_io_getevents(context, min_count, count, events, timeout);
  CheckOwner();
  const int result = __real_io_getevents(context, min_count, count, events, timeout);
  CheckOwner();
  ++cq_calls;
  for (int i = 0; i < result; ++i) {
    const auto found = pending.find(events[i].obj);
    assert(found != pending.end());
    assert(found->second.tid == owner);
    assert(events[i].data == found->second.data);
    if (photon::CURRENT != found->second.fiber) ++distinct_cq_fiber;
    pending.erase(found);
    ++reaped;
  }
  return result;
}
extern "C" ssize_t __wrap_libaio_pread(int fd, void* buffer, size_t count, off_t offset) {
  if (file_io_mock::enabled) {
    photon::thread_yield();
    return ::pread(fd, buffer, count, offset);
  }
  if (!owner) return __real_libaio_pread(fd, buffer, count, offset);
  CheckOwner();
  auto* fiber = photon::CURRENT;
  const auto result = __real_libaio_pread(fd, buffer, count, offset);
  CheckReturn(fiber);
  return result;
}
extern "C" ssize_t __wrap_libaio_pwrite(int fd, const void* buffer, size_t count, off_t offset) {
  if (file_io_mock::enabled) {
    photon::thread_yield();
    return ::pwrite(fd, buffer, count, offset);
  }
  if (!owner) return __real_libaio_pwrite(fd, buffer, count, offset);
  CheckOwner();
  auto* fiber = photon::CURRENT;
  const auto result = __real_libaio_pwrite(fd, buffer, count, offset);
  CheckReturn(fiber);
  return result;
}
extern "C" void BeginAioOwnerAudit() {
  owner = ::syscall(SYS_gettid);
  assert(photon::CURRENT != nullptr);
  initial_switches = photon::get_vcpu()->switch_count;
  assert(::getrusage(RUSAGE_THREAD, &initial_usage) == 0);
}
extern "C" void FinishAioOwnerAudit() {
  CheckOwner();
  assert(pending.empty() && submitted > 0 && submitted == reaped);
  assert(returned == submitted && distinct_cq_fiber > 0);
  rusage final_usage{};
  assert(::getrusage(RUSAGE_THREAD, &final_usage) == 0);
  std::cout << "PASS actual libaio ownership audit: owner_tid=" << owner << " submitted=" << submitted
            << " reaped=" << reaped << " same_request_fiber_returns=" << returned << " cq_calls=" << cq_calls
            << " completions_on_distinct_photon_fiber=" << distinct_cq_fiber
            << " photon_coroutine_switches=" << photon::get_vcpu()->switch_count - initial_switches
            << " os_voluntary_switches=" << final_usage.ru_nvcsw - initial_usage.ru_nvcsw
            << " os_involuntary_switches=" << final_usage.ru_nivcsw - initial_usage.ru_nivcsw << '\n';
  std::cout << "TID ownership does not imply zero OS scheduling or zero coroutine switches. "
               "Instrumented correctness run, not a performance measurement.\n";
}
}  // namespace kytestore::tests::aio_owner_audit
