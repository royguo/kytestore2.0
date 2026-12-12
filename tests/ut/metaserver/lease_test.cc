#include <array>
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

  // Different parents compete on a fresh shared slot. The losing batch must leave no private slot behind.
  const char* names[] = {"left", "right"};
  const auto claims = std::array{f.Mut(), f.Mut()};
  for (size_t i = 0; i < 2; ++i) {
    assert(f.a->ChangeLease(f.Mut(), 1, names[i], KYTESTORE_LEASE_ACQUIRE, 200 + i, 0, 60000, {}, grants[i]).ok());
  }
  std::vector<BlobId> heads[2];
  const auto bind = [&](size_t i) {
    const uint64_t ids[] = {i, 2};
    start.arrive_and_wait();
    results[i] = meta_fixture::RetryConcurrentUpdate([&] {
      return (i ? f.b : f.a)
          ->ChangeLeaseHeads(claims[i], 1, names[i], grants[i].owner, grants[i].fence, "overlap", ids, {}, heads[i]);
    });
  };
  std::thread contender([&] { bind(1); });
  bind(0);
  contender.join();
  const auto bound = results[0].ok() ? 0 : 1;
  assert(results[bound].ok() && heads[bound].size() == 2);
  assert(results[1 - bound].code == KYTESTORE_BUSY && heads[1 - bound].empty());
  const uint64_t all[] = {0, 1, 2};
  assert(f.b->ChangeLeaseHeads(f.Mut(), 1, names[bound], grants[bound].owner, grants[bound].fence, "overlap", all, {},
                               heads[bound])
             .ok());
  assert(heads[bound].size() == 3);
}

// No Cache or RS dependency. Two distinct leases contend for a set of persistent heads.
static void BoundHeads() {
  meta_fixture::Fixture f;
  kytestore_lease_state_t a{}, b{};
  const auto grant = [&](std::string_view name, uint64_t id, auto& token) {
    assert(f.a->ChangeLease(f.Mut(), 1, name, KYTESTORE_LEASE_ACQUIRE, id, 0, 5000, {}, token).ok());
  };
  grant("a", 1, a);
  grant("b", 2, b);
  std::vector<BlobId> heads;
  const auto change = [&](const auto& mutation, std::string_view name, const auto& token, std::vector<uint64_t> ids,
                          BlobId head = {}) {
    return f.b->ChangeLeaseHeads(mutation, 1, name, token.owner, token.fence, "directory", ids, head, heads).code;
  };
  BlobId first{f.call.cluster_id, (uint64_t{1} << 48) | 18}, second{first.high, first.low + 1};
  assert(change(f.Mut(), "a", a, {}) == KYTESTORE_INVALID_ARGUMENT);
  assert(change(f.Mut(), "a", a, {1, 1}) == KYTESTORE_INVALID_ARGUMENT);
  assert(change(f.Mut(), "a", a, {2, 1}) == KYTESTORE_INVALID_ARGUMENT);
  assert(change(f.Mut(), "a", a, {1, 2}, first) == KYTESTORE_INVALID_ARGUMENT);
  assert(change(f.Mut(), "a", a, {1}, {first.high, (uint64_t{2} << 48) | 18}) == KYTESTORE_INVALID_ARGUMENT);
  assert(change(f.Mut(), "a", a, {1}, first) == KYTESTORE_CONFLICT);
  const auto bind = f.Mut();
  assert(change(bind, "a", a, {1, 2}) == KYTESTORE_OK && heads.size() == 2 && !heads[0].low);
  assert(change(f.Mut(), "a", a, {1}, first) == KYTESTORE_OK);
  assert(change(f.Mut(), "a", a, {2}, second) == KYTESTORE_OK);
  assert(change(bind, "a", a, {1, 2}) == KYTESTORE_OK && !heads[0].low);
  assert(change(bind, "a", a, {1}) == KYTESTORE_CONFLICT);
  assert(change(f.Mut(), "b", b, {0, 1}) == KYTESTORE_BUSY && heads.empty());
  // The early slot in the rejected batch must still be available.
  assert(change(f.Mut(), "a", a, {0}) == KYTESTORE_OK);
  assert(change(f.Mut(), "b", b, {1}, second) == KYTESTORE_CONFLICT);
  assert(f.a->ChangeLease(f.Mut(), 1, "a", KYTESTORE_LEASE_RELEASE, a.owner, a.fence, 0, {}, a).ok());
  f.Restart();
  assert(change(f.Mut(), "b", b, {0, 1, 2}) == KYTESTORE_OK && !heads[0].low && heads[1].low == first.low &&
         heads[2].low == second.low);
  const auto stale = b;
  f.store.now = b.expires_us;
  assert(change(f.Mut(), "b", b, {1}, second) == KYTESTORE_CONFLICT);
  grant("b", 2, b);
  assert(change(f.Mut(), "b", b, {1}, second) == KYTESTORE_CONFLICT);
  assert(change(f.Mut(), "b", b, {1}) == KYTESTORE_OK && heads[0].low == first.low);
  assert(change(f.Mut(), "b", stale, {1}, second) == KYTESTORE_CONFLICT);
  grant("a", 1, a);
  assert(change(f.Mut(), "a", a, {2}) == KYTESTORE_OK && heads[0].low == second.low);
  assert(change(f.Mut(), "a", a, {1}) == KYTESTORE_BUSY);
}

void NamedLeaseContract() {
  BoundHeads();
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
