#include "file_faults.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <mutex>
#include <thread>
#include <utility>

#include "kytestore/c/blob.h"
#include "kytestore/c/lease.h"
#include "kytestore/c/topology.h"

enum class Fault {
  None,
  CrashBefore,
  CrashAfter,
  LoseReply,
  SlowSync,
  BlockSync,
  FailRenew,
  Full,
  Unavailable,
  Busy,
  RepeatedBusy,
  LostAppend
};
static std::atomic<Fault> fault{Fault::None};

static std::mutex gate;
static std::condition_variable changed;
static bool blocked = false;

bool WaitForBlockedSync() {
  std::unique_lock lock(gate);
  return changed.wait_for(lock, std::chrono::seconds(6), [] { return blocked; });
}

void ResumeSync() {
  std::lock_guard lock(gate);
  blocked = false;
  changed.notify_all();
}

bool ArmFileFault(std::string_view name) {
  if (name == "before")
    fault = Fault::CrashBefore;
  else if (name == "after")
    fault = Fault::CrashAfter;
  else if (name == "lost")
    fault = Fault::LoseReply;
  else if (name == "slow")
    fault = Fault::SlowSync;
  else if (name == "fail-renew")
    fault = Fault::FailRenew;
  else if (name == "block")
    fault = Fault::BlockSync;
  else if (name == "full")
    fault = Fault::Full;
  else if (name == "busy")
    fault = Fault::Busy;
  else if (name == "busy-twice")
    fault = Fault::RepeatedBusy;
  else if (name == "lost-append")
    fault = Fault::LostAppend;
  else if (name == "unavailable")
    fault = Fault::Unavailable;
  else
    return false;
  return true;
}
// Only the test executable wraps the installed public ABI. The real MS and Blob IO remain on the path.
static thread_local ForegroundIo io;
ForegroundIo TakeForegroundIo() { return std::exchange(io, {}); }

extern "C" decltype(kytestore_blob_topology_list) __real_kytestore_blob_topology_list;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_topology_list(kytestore_blob_client_t* client,
                                                                       kytestore_topology_scope_t scope,
                                                                       kytestore_topology_snapshot_t* snapshot) {
  ++io.lists;
  return __real_kytestore_blob_topology_list(client, scope, snapshot);
}

extern "C" decltype(kytestore_blob_inspect_lease) __real_kytestore_blob_inspect_lease;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_inspect_lease(kytestore_blob_client_t* client, uint16_t ns,
                                                                       kytestore_blob_string_view_t resource,
                                                                       kytestore_lease_state_t* result) {
  ++io.inspections;
  return __real_kytestore_blob_inspect_lease(client, ns, resource, result);
}
extern "C" decltype(kytestore_blob_append_with_timeout) __real_kytestore_blob_append_with_timeout;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_append_with_timeout(kytestore_blob_handle_t* handle,
                                                                             const void* data, size_t length,
                                                                             kytestore_blob_append_result_t* result,
                                                                             uint32_t timeout,
                                                                             kytestore_blob_completion_t done) {
  ++io.appends;
  // Lose a successful Append response, so replay on the original handle would duplicate real data.
  auto s = __real_kytestore_blob_append_with_timeout(handle, data, length, result, timeout, done);
  if (!s.code) {
    Fault mode = Fault::RepeatedBusy;
    if (fault.compare_exchange_strong(mode, Fault::Busy)) return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_BUSY};
    mode = Fault::Busy;
    if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_BUSY};
    mode = Fault::LostAppend;
    if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_OUTCOME_UNKNOWN, KYTESTORE_IO_ERROR};
  }
  return s;
}
extern "C" decltype(kytestore_blob_pread_with_timeout) __real_kytestore_blob_pread_with_timeout;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_pread_with_timeout(kytestore_blob_handle_t* handle,
                                                                            uint64_t offset, void* buf, size_t length,
                                                                            size_t* bytes, uint32_t timeout,
                                                                            kytestore_blob_completion_t done) {
  ++io.reads;
  return __real_kytestore_blob_pread_with_timeout(handle, offset, buf, length, bytes, timeout, done);
}
extern "C" decltype(kytestore_blob_change_lease) __real_kytestore_blob_change_lease;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_change_lease(kytestore_blob_client_t* client, uint16_t ns,
                                                                      kytestore_blob_string_view_t resource,
                                                                      kytestore_lease_action_t action, uint64_t owner,
                                                                      uint64_t fence, uint32_t ttl,
                                                                      kytestore_blob_id_t head,
                                                                      kytestore_lease_state_t* out) {
  ++io.mutations;
  Fault mode = Fault::FailRenew;
  if (action == KYTESTORE_LEASE_RENEW && fault.compare_exchange_strong(mode, Fault::None))
    return {KYTESTORE_UNAVAILABLE, 0};
  mode = Fault::None;
  if (action == KYTESTORE_LEASE_PUBLISH && std::string_view(resource.data, resource.size).starts_with("cache-bucket/"))
    mode = fault.exchange(Fault::None);
  if (mode == Fault::CrashBefore) std::_Exit(74);
  auto s = __real_kytestore_blob_change_lease(client, ns, resource, action, owner, fence, ttl, head, out);
  if (s.code == KYTESTORE_OK && mode == Fault::CrashAfter) std::_Exit(75);
  if (s.code == KYTESTORE_OK && mode == Fault::LoseReply) return {KYTESTORE_OUTCOME_UNKNOWN, 0};
  return s;
}
extern "C" decltype(kytestore_blob_sync) __real_kytestore_blob_sync;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_sync(kytestore_blob_handle_t* handle, uint64_t* end) {
  ++io.syncs;
  Fault mode = Fault::Full;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_NO_SPACE, 0};
  mode = Fault::BlockSync;
  if (fault.compare_exchange_strong(mode, Fault::None)) {
    std::unique_lock lock(gate);
    blocked = true;
    changed.notify_all();
    if (!changed.wait_for(lock, std::chrono::seconds(8), [] { return !blocked; }))
      return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  }
  mode = Fault::SlowSync;
  if (fault.compare_exchange_strong(mode, Fault::None)) std::this_thread::sleep_for(std::chrono::milliseconds(1400));
  return __real_kytestore_blob_sync(handle, end);
}
extern "C" decltype(kytestore_blob_stat) __real_kytestore_blob_stat;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_stat(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                              kytestore_blob_stat_t* stat) {
  Fault mode = Fault::Unavailable;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_UNAVAILABLE, 0};
  return __real_kytestore_blob_stat(client, id, stat);
}
