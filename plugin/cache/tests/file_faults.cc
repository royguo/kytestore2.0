#include "file_faults.h"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <thread>

#include "kytestore/c/blob.h"
#include "kytestore/c/lease.h"

enum class Fault { None, CrashBefore, CrashAfter, LoseReply, SlowSync, Full, Unavailable };
static std::atomic<Fault> fault{Fault::None};

bool ArmFileFault(std::string_view name) {
  if (name == "before")
    fault = Fault::CrashBefore;
  else if (name == "after")
    fault = Fault::CrashAfter;
  else if (name == "lost")
    fault = Fault::LoseReply;
  else if (name == "slow")
    fault = Fault::SlowSync;
  else if (name == "full")
    fault = Fault::Full;
  else if (name == "unavailable")
    fault = Fault::Unavailable;
  else
    return false;
  return true;
}
// Only the test executable wraps the installed public ABI. The real MS and Blob IO remain on the path.
extern "C" decltype(kytestore_blob_change_lease) __real_kytestore_blob_change_lease;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_change_lease(kytestore_blob_client_t* client, uint16_t ns,
                                                                      kytestore_blob_string_view_t resource,
                                                                      kytestore_lease_action_t action, uint64_t owner,
                                                                      uint64_t fence, uint32_t ttl,
                                                                      kytestore_blob_id_t head,
                                                                      kytestore_lease_state_t* out) {
  Fault mode = Fault::None;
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
  Fault mode = Fault::Full;
  if (fault.compare_exchange_strong(mode, Fault::None)) return {KYTESTORE_NO_SPACE, 0};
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
