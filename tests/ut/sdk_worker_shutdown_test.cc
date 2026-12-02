#include <atomic>
#include <cassert>
#include <cstdlib>

#include "../../src/client/sdk_runtime.h"

namespace kytestore::tests::sdk_worker_shutdown {
static std::atomic<bool> release_unit, hint_settled, transport_returned;

static void LateUnit(void*, bool started) {
  assert(started);
  release_unit.wait(false);
  // A delayed shard can still need the native transport and can submit a disk-check hint after PRead succeeds.
  assert(kytestore_io_call_native([](void*) { transport_returned = true; }, nullptr) == KYTESTORE_OK);
  const auto s = kytestore_io_post_shared(
      kytestore_io_group::kRequests, 256U << 10,
      [](void*, bool ran) {
        assert(ran);
        hint_settled = true;
      },
      nullptr);
  if (s == KYTESTORE_CLOSED)
    hint_settled = true;
  else
    assert(s == KYTESTORE_OK);
}

int Entry(int, char**) {
  // The runner gives this case its own process. With independent static pools, the later-created request
  // pool was destroyed before the unit resumed. Require the late report to finish or be explicitly declined.
  assert(std::atexit([] { assert(hint_settled.load() && transport_returned.load()); }) == 0);
  assert(kytestore_io_post_shared(kytestore_io_group::kUnits, 256U << 10, LateUnit, nullptr) == KYTESTORE_OK);
  assert(std::atexit([] {
           release_unit = true;
           release_unit.notify_one();
         }) == 0);
  assert(kytestore_io_post_shared(
             kytestore_io_group::kRequests, 256U << 10, [](void*, bool) {}, nullptr) == KYTESTORE_OK);
  return 0;
}
}  // namespace kytestore::tests::sdk_worker_shutdown
