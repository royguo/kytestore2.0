#include <cassert>
#include <map>
#include <set>

#include "metaserver/background/work_claim.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

static void SharedAdmissionContract() {
  PhysicalAdmission admission(3);
  PhysicalAdmission::Clock::time_point now{};
  constexpr auto interval = std::chrono::milliseconds(ServiceOptions::kPressureClaimIntervalMs);
  assert(admission.ClaimLimit(0, 128, true, now) == ServiceOptions::kPressureClaimTickets);
  assert(!admission.ClaimLimit(1, 128, false, now + std::chrono::microseconds(1)));
  now += interval;
  assert(!admission.ClaimLimit(0, 128, true, now));
  assert(admission.ClaimLimit(1, 128, true, now) == ServiceOptions::kPressureClaimTickets);
  now += interval;
  assert(!admission.ClaimLimit(0, 128, true, now));
  // Worker 2 has no available lanes. Its absent turn cannot block healthy disks indefinitely.
  assert(admission.ClaimLimit(0, 128, true, now + interval / 2) == ServiceOptions::kPressureClaimTickets);

  const ChunkServerTarget disk{"node", "a"}, other{"node", "b"};
  auto first = admission.TryReserve(disk);
  auto second = admission.TryReserve(disk);
  assert(first && second && !admission.TryReserve(disk) && admission.TryReserve(other));
  auto flight = std::move(first);
  assert(!first && !admission.TryReserve(disk));
  second = {};
  assert(admission.TryReserve(disk));
  flight = {};
  assert(admission.TryReserve(disk));

  // Uneven worker counts must cover each bucket exactly once. An idle lap preserves each bucket's own cursor.
  std::set<unsigned> visited;
  for (unsigned id = 0; id < 3; ++id) {
    WorkClaimSweep sweep(id, 3);
    WorkClaimWindow window;
    bool more;
    do {
      sweep.Start(window);
      assert(window.bucket && visited.insert(*window.bucket).second && !window.through_us);
      window.through_us = 100 + *window.bucket;
      window.next = {Table::Ready, window.through_us};
      more = sweep.Advance(window, false);
    } while (more);
    sweep.Start(window);
    assert(window.bucket == id && window.through_us == 100 + id && window.next.owner == window.through_us);
  }
  assert(visited.size() == GroupClaimPolicy::kBuckets);
}

// A bucketed claimant and an unrestricted peer can take turns after an MS restart. Check both the
// indexed PostgreSQL scan and the logical-store fallback, including rejection of a late first proof.
void GroupBucketClaimContract(Fixture& f, MetadataStore& store) {
  f.options.claim_lease_us = 30'000'000;
  f.Restart();
  constexpr unsigned kGroups = 8;
  std::map<uint64_t, unsigned> expected;
  std::set<unsigned> buckets;
  for (unsigned i = 0; i < kGroups || buckets.size() < 2; ++i) {
    assert(i < 256);
    auto blob = f.SeedSealedGroup("bucket-" + std::to_string(i));
    ReadView view;
    assert(f.a->GetChunks(f.call, blob, {0, 1}, view).ok());
    const auto id = view.chunks.front().plan.key.chunk_id;
    expected[id] = 0;
    buckets.insert(GroupClaimPolicy::Bucket(id));
  }
  assert(buckets.size() > 1);
  std::vector<WorkResult> held;
  for (unsigned bucket = 0; bucket < GroupClaimPolicy::kBuckets; ++bucket) {
    WorkClaimWindow window;
    window.free_lanes = 16;
    window.bucket = bucket;
    std::vector<ReplicaWork> page;
    bool advanced;
    do {
      assert(f.a->ClaimReady(f.call, "bucket", 3, page, advanced, &window).ok());
      for (const auto& w : page) {
        assert(GroupClaimPolicy::Bucket(w.target.chunk.chunk_id) == bucket && w.ticket.claim_generation == 1);
        ++expected.at(w.target.chunk.chunk_id);
        WorkResult proof{w, {}, {}};
        assert(f.chunks.ApplyWork(f.call, w, proof.evidence).ok());
        if (held.empty()) {
          held.push_back(std::move(proof));
        } else {
          assert(f.b->ReportResults(f.call, {&proof, 1}).ok());
        }
      }
    } while (!page.empty() || advanced);
  }
  for (const auto& [id, count] : expected) assert(count == 3);
  // Advance only the held ticket to the current database time. No wall-clock sleep is needed.
  const auto& old = held.front().work;
  assert(store
             .Run(f.call, true,
                  [&](Transaction& tx) -> Status {
                    const auto& original = tx.Required<TaskRecord>({Table::Work, old.ticket.task_id});
                    auto expired = original;
                    expired.expires = tx.NowMicros();
                    tx.SaveTask(&original, std::move(expired));
                    return {};
                  })
             .ok());
  std::vector<ReplicaWork> last;
  assert(f.b->ClaimWork(f.call, "replacement", 64, last).ok() && last.size() == 1);
  assert(last[0].ticket.task_id == old.ticket.task_id && last[0].ticket.claim_generation == 2);
  assert(f.a->ReportResults(f.call, held).code == KYTESTORE_CONFLICT);
  held[0].work = std::move(last[0]);
  assert(f.b->ReportResults(f.call, held).ok());
  assert(store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    assert(tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 1).empty());
                    for (const auto& [id, count] : expected) {
                      const auto& g = tx.Required<GroupRecord>({Table::Group, id});
                      assert(g.durable.size() == count && std::ranges::all_of(g.durable, [](bool bit) { return bit; }));
                    }
                    return {};
                  })
             .ok());
}

void LocalGroupClaimContract() {
  SharedAdmissionContract();
  Fixture f;
  GroupBucketClaimContract(f, f.store);
}
}  // namespace kytestore::tests::metaserver_service
