#include <cassert>
#include <condition_variable>
#include <thread>

#include "../../src/metaserver/physical_worker.h"
#include "metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

// Hold one physical response across a claim takeover and corrupt a sibling's first receipt. The third disk is healthy.
class DelayedSeals final : public ChunkControlClient {
 public:
  Status ApplyWork(const Call&, const ReplicaWork& work, WorkEvidence& evidence) override {
    const auto slot = work.target.replica.slot;
    if (!slot) {
      std::unique_lock lock(mutex);
      entered = true;
      gate.notify_all();
      gate.wait(lock, [&] { return released; });
    }
    auto end = std::get<SealWork>(work.action).seal_length;
    evidence = UnitWorkReceipt{work.target, work.ticket.decision_revision, end + (slot == 1), true};
    return {};
  }
  Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) override { return {KYTESTORE_UNSUPPORTED}; }
  Status ListReplicaInventory(const Call&, const DiskSession&, uint64_t, std::optional<uint64_t>, uint32_t,
                              InventoryPage&) override {
    return {KYTESTORE_UNSUPPORTED};
  }
  Status InspectTail(const Call&, const ChunkPlan&, uint64_t&) override { return {KYTESTORE_UNSUPPORTED}; }
  std::mutex mutex;
  std::condition_variable gate;
  bool entered = false, released = false;
};

void SealWorkerContract() {
  Fixture f;
  auto blob = f.SeedSealedGroup("slow-physical-seal");
  ReadView view;
  assert(f.a->GetChunks(f.call, blob, {0, 1}, view).ok());
  auto id = view.chunks.front().plan.key.chunk_id;
  auto durable = [&] {
    std::vector<bool> mask;
    assert(f.store
               .Run(f.call, false,
                    [&](Transaction& tx) -> Status {
                      mask = tx.Required<GroupRecord>({Table::Group, id}).durable;
                      return {};
                    })
               .ok());
    return mask;
  };
  DelayedSeals disks;
  Service service(f.call.namespace_id, f.store, f.root, disks, f.options);
  PhysicalWorker worker(service, f.call, "slow-ms", 3);
  std::atomic<bool> stopping{};
  std::thread pump([&] { worker.Run(stopping); });
  {
    std::unique_lock lock(disks.mutex);
    assert(disks.gate.wait_for(lock, std::chrono::seconds(5), [&] { return disks.entered; }));
  }
  const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!durable()[2] && std::chrono::steady_clock::now() < until)
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  assert(durable() == std::vector<bool>({false, false, true}));
  // Stop new claims on the first MS. Its outstanding RPC may still succeed after a peer owns both missing slots.
  stopping = true;
  f.ExpireClaims();
  std::vector<ReplicaWork> missing;
  assert(f.b->ClaimWork(f.call, "successor", 8, missing).ok() && missing.size() == 2);
  {
    std::lock_guard lock(disks.mutex);
    disks.released = true;
    disks.gate.notify_all();
  }
  pump.join();
  assert(durable() == std::vector<bool>({false, false, true}));
  for (auto& work : missing) {
    assert(work.ticket.claim_generation == 2);
    WorkEvidence proof;
    assert(f.chunks.ApplyWork(f.call, work, proof).ok());
    assert(f.b->ReportWork(f.call, work.ticket, work.target, {}, proof).ok());
    assert(f.b->ReportWork(f.call, work.ticket, work.target, {}, proof).ok());
  }
  assert(durable() == std::vector<bool>({true, true, true}));
}
}  // namespace kytestore::tests::metaserver_service
