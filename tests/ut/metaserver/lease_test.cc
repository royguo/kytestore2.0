#include <barrier>
#include <cassert>
#include <thread>

#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
void ConcurrentNamedLeaseContract(meta_fixture::Fixture& f) {
  std::barrier start(2);
  const auto first = f.Mut(), second = f.Mut();
  kytestore_lease_state_t grants[2]{};
  Status results[2]{};
  const auto acquire = [&](size_t slot) {
    start.arrive_and_wait();
    results[slot] = meta_fixture::RetryConcurrentUpdate([&] {
      return (slot ? f.b : f.a)
          ->ChangeLease(slot ? second : first, 1, "competing", KYTESTORE_LEASE_ACQUIRE, 100 + slot, 0, 60000, {},
                        grants[slot]);
    });
  };
  std::thread other([&] { acquire(1); });
  acquire(0);
  other.join();
  assert(results[0].ok() != results[1].ok());
  const auto winner = results[0].ok() ? 0 : 1;
  assert(results[1 - winner].code == KYTESTORE_BUSY && grants[winner].fence == 1);
  kytestore_lease_state_t read{};
  assert(f.b->InspectLease(f.call, 1, "competing", read).ok() && read.owner == grants[winner].owner);
}

void NamedLeaseContract() {
  meta_fixture::Fixture f;
  ConcurrentNamedLeaseContract(f);
  kytestore_lease_state_t state{}, replay{}, second{};
  const auto original = f.Mut();
  const auto change = [&](auto& service, const auto& mutation, uint32_t action, uint64_t owner, uint64_t fence,
                          uint32_t ttl, BlobId head, auto& out) {
    return service->ChangeLease(mutation, 1, "manifest", action, owner, fence, ttl, head, out);
  };
  assert(f.a->InspectLease(f.call, 1, "manifest", state).code == KYTESTORE_NOT_FOUND);
  assert(change(f.a, original, KYTESTORE_LEASE_ACQUIRE, 10, 0, 10, {}, state).ok());
  assert(state.fence == 1 && state.expires_us == f.store.now + 10000);
  assert(change(f.b, original, KYTESTORE_LEASE_ACQUIRE, 10, 0, 10, {}, replay).ok());
  assert(replay.fence == state.fence && replay.expires_us == state.expires_us);
  assert(change(f.b, original, KYTESTORE_LEASE_ACQUIRE, 10, 0, 20, {}, replay).code == KYTESTORE_CONFLICT);
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_ACQUIRE, 20, 0, 1, {}, replay).code == KYTESTORE_BUSY);
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_RENEW, 20, 1, 1, {}, replay).code == KYTESTORE_CONFLICT);
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_RENEW, 10, 1, 30, {}, replay).ok());
  BlobId head{f.call.cluster_id, (uint64_t{1} << 48) | 9};
  assert(change(f.a, f.Mut(), KYTESTORE_LEASE_PUBLISH, 10, 1, 0, head, state).ok());
  f.store.now = replay.expires_us;
  assert(f.b->InspectLease(f.call, 1, "manifest", state).ok() && !state.owner && state.head.low == head.low);
  f.Restart();
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_ACQUIRE, 20, 0, 10, {}, second).ok());
  assert(second.fence == 2 && second.head.low == head.low);
  for (auto action : {KYTESTORE_LEASE_RELEASE, KYTESTORE_LEASE_RENEW, KYTESTORE_LEASE_PUBLISH}) {
    assert(change(f.a, f.Mut(), action, 10, 1, action == KYTESTORE_LEASE_RENEW ? 10 : 0,
                  action == KYTESTORE_LEASE_PUBLISH ? head : BlobId{}, replay)
               .code == KYTESTORE_CONFLICT);
  }
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_RELEASE, 20, 2, 0, {}, replay).ok() && !replay.owner);
  assert(change(f.a, f.Mut(), KYTESTORE_LEASE_RELEASE, 20, 2, 0, {}, replay).ok() && !replay.owner);
  assert(change(f.b, f.Mut(), KYTESTORE_LEASE_RELEASE, 99, 2, 0, {}, replay).code == KYTESTORE_CONFLICT);
  assert(change(f.a, f.Mut(), KYTESTORE_LEASE_ACQUIRE, 10, 0, 0, {}, replay).code == KYTESTORE_INVALID_ARGUMENT);
  assert(f.a->ChangeLease(f.Mut(), 99, "manifest", KYTESTORE_LEASE_ACQUIRE, 10, 0, 1, {}, replay).code ==
         KYTESTORE_NAMESPACE_NOT_FOUND);
}
}  // namespace kytestore::tests::metaserver_service
