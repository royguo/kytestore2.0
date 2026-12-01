#include <cassert>
#include <condition_variable>
#include <thread>

#ifdef KYTE_HAS_PHOTON
#include "../../src/client/cooperative_condition.h"
#include "../../src/client/native_control.h"
#endif
#include "../../src/metaserver/background/physical_worker.h"
#include "../../src/metaserver/background/work_claim.h"
#include "metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

static void DispatchPlanContract() {
  assert(WorkClaimWindow::ClaimLimit(0, false, true) == 0);
  assert(WorkClaimWindow::ClaimLimit(16, false, false) == ServiceOptions::kMaxWorkClaim);
  assert(WorkClaimWindow::ClaimLimit(16, true, false) == 0);
  assert(WorkClaimWindow::ClaimLimit(16, true, true) == 16 * ServiceOptions::kPhysicalPerDisk);

  assert(WorkClaimWindow::ClaimLimit(1, true, true) == 2);
  assert(WorkClaimWindow::ClaimLimit(128, true, true) == ServiceOptions::kPressureClaimTickets);

  const ChunkServerTarget disk{"node-a", "ssd"}, other{"node-b", "ssd"};
  ReplicaWork seal{};
  seal.target.replica.target = disk;
  seal.target.replica.unique_id = 7;
  seal.action = SealWork{};
  auto sibling = seal;
  sibling.target.replica.target = other;
  WorkClaimWindow window;
  window.free_lanes = 1;
  window.busy = {disk};

  // Joining a previously planned packet consumes no new lane, even across an intervening disk.
  assert(window.Assign(seal) && window.Assign(sibling));
  for (size_t i = 1; i < protocol::kDiskSealBatch; ++i) {
    assert(window.Assign(seal));
    assert(window.assignment.back() == 0);
  }
  assert(window.packets.size() == 2 && window.packets[0].entries == protocol::kDiskSealBatch);
  assert(window.packets[1].disk == other && window.packets[1].entries == 1 && window.assignment[1] == 1);
  const auto count = window.assignment.size();
  assert(!window.Assign(seal) && window.assignment.size() == count);
  window.busy.clear();
  assert(window.Assign(seal) && window.assignment.back() == 2 && window.packets[2].entries == 1);

  // A retry, an unbound or admission Seal, a frozen Seal and a Delete must each start an individual RPC.
  const auto individual = [&](const ReplicaWork& work) {
    WorkClaimWindow page;
    page.free_lanes = 2;
    assert(page.Assign(seal) && page.Assign(work));
    assert(page.packets.size() == 2 && !page.packets[1].batch && page.packets[1].entries == 1);
    assert(!page.Assign(work) && page.assignment.size() == 2);
    assert(page.Assign(seal) && page.assignment.back() == 0);
    auto other_work = work;
    other_work.target.replica.target = other;
    assert(!page.Assign(other_work) && page.assignment.size() == 3);
    assert(page.Assign(sibling) && page.assignment.back() == 2);
  };
  auto single = seal;
  single.ticket.claim_generation = 1;
  individual(single);
  single = seal;
  single.target.replica.unique_id = 0;
  individual(single);
  single = seal;
  std::get<SealWork>(single.action).admit = true;
  individual(single);
  single = seal;
  std::get<SealWork>(single.action).freeze = {8, 1};
  individual(single);
  single.action = DeleteWork{};
  individual(single);
}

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
#ifdef KYTE_HAS_PHOTON
  kytestore::client::CooperativeCondition gate;
#else
  std::condition_variable gate;
#endif
  bool entered = false, released = false;
};

// Two independent decisions on each disk share a packet. One bit is missing from one disk's first reply.
class PartialSeals final : public ChunkControlClient {
 public:
  explicit PartialSeals(const ChunkClient& chunks) : chunks_(chunks) {}
  Status SealBatch(const Call&, const ReplicaSlot& disk, std::span<const protocol::DiskSeal> items,
                   uint64_t& confirmed) override {
    assert(items.size() == 2);
    ++packets;
    for (size_t i = 0; i < items.size(); ++i) {
      const auto& item = items[i];
      const auto unit = std::ranges::find_if(chunks_.units, [&](const auto& pair) {
        return pair.first.first == item.chunk && pair.second.slot.target == disk.target;
      });
      assert(unit != chunks_.units.end() && unit->second.slot.unique_id == item.uid);
      assert(unit->second.length == item.end && item.revision && item.time && item.task);
      if (item.uid != missing_uid) confirmed |= UINT64_C(1) << i;
    }
    return {};
  }
  Status ApplyWork(const Call&, const ReplicaWork& w, WorkEvidence& evidence) override {
    assert(w.target.replica.unique_id == missing_uid && w.ticket.claim_generation > 1);
    ++retries;
    evidence = UnitWorkReceipt{w.target, w.ticket.decision_revision, std::get<SealWork>(w.action).seal_length, true};
    return {};
  }
  Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) override { return {KYTESTORE_UNSUPPORTED}; }
  Status ListReplicaInventory(const Call&, const DiskSession&, uint64_t, std::optional<uint64_t>, uint32_t,
                              InventoryPage&) override {
    return {KYTESTORE_UNSUPPORTED};
  }
  Status InspectTail(const Call&, const ChunkPlan&, uint64_t&) override { return {KYTESTORE_UNSUPPORTED}; }
  uint64_t missing_uid = 0;
  std::atomic<unsigned> packets{0}, retries{0};

 private:
  const ChunkClient& chunks_;
};

static void MixedReceiptContract() {
  Fixture f;
  f.SeedSealedGroup("one-invalid-receipt");
  std::vector<ReplicaWork> work;
  assert(f.a->ClaimWork(f.call, "reporter", 3, work).ok());
  assert(work.size() == 3);
  std::vector<WorkResult> receipts;
  for (const auto& w : work)
    receipts.push_back(
        {w, {}, UnitWorkReceipt{w.target, w.ticket.decision_revision, std::get<SealWork>(w.action).seal_length, true}});
  ++std::get<UnitWorkReceipt>(receipts[1].evidence).physical_end;
  assert(f.a->ReportResults(f.call, receipts).code == KYTESTORE_CONFLICT);
  assert(f.a->WorkMetricsText().find("kytestore_metaserver_batched_seal_receipts_total 2\n") != std::string::npos);
  const auto& w = work[1];
  assert(f.b->ReportWork(
                f.call, w.ticket, w.target, {},
                UnitWorkReceipt{w.target, w.ticket.decision_revision, std::get<SealWork>(w.action).seal_length, true})
             .ok());
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    assert(tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 1).empty());
                    const auto& g = tx.Required<GroupRecord>({Table::Group, w.target.chunk.chunk_id});
                    assert(std::ranges::all_of(g.durable, [](bool durable) { return durable; }));
                    return {};
                  })
             .ok());
}

static void PartialBatchContract() {
  Fixture f;
  f.options.claim_lease_us = 1000000;
  f.root.disks.resize(3);
  f.Restart();
  std::vector<uint64_t> groups;
  PartialSeals disks(f.chunks);
  for (const auto* name : {"batch-a", "batch-b"}) {
    const auto blob = f.SeedSealedGroup(name);
    ReadView view;
    assert(f.a->GetChunks(f.call, blob, {0, 1}, view).ok());
    const auto& plan = view.chunks.front().plan;
    groups.push_back(plan.key.chunk_id);
    disks.missing_uid = plan.replicas.front().unique_id;
  }
  Service service(f.call.namespace_id, f.store, f.root, disks, f.options);
  const auto run = [&](unsigned expected) {
    // One lane must drain multiple disks from the same bounded page, across a worker restart.
    PhysicalWorker worker(service, service.Executor(), f.call, "ms-partial", 1, f.options.claim_lease_us);
    std::atomic<bool> stop{};
    std::thread thread([&] { worker.Run(stop); });
    const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    unsigned count = 0;
    do {
      assert(f.store
                 .Run(f.call, false,
                      [&](Transaction& tx) -> Status {
                        count = 0;
                        for (auto group : groups) {
                          const auto& g = tx.Required<GroupRecord>({Table::Group, group});
                          for (size_t i = 0; i < g.durable.size(); ++i) {
                            if (expected == 5 && g.chunk.plan.replicas[i].unique_id == disks.missing_uid)
                              assert(!g.durable[i]);
                            count += g.durable[i];
                          }
                        }
                        return {};
                      })
                 .ok());
      if (count != expected) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    } while (count != expected && std::chrono::steady_clock::now() < until);
    stop = true;
    thread.join();
    assert(count == expected);
  };
  run(5);
  assert(disks.packets == 3 && disks.retries == 0);
  f.ExpireClaims();
  run(6);
  assert(disks.packets == 3 && disks.retries == 1);
}

#ifdef KYTE_HAS_PHOTON
// Model a slow discovery, many waiting disks and one failed attempt on the same scheduler.
class ParkedDisks final : public PhysicalWorkQueue, public ChunkControlClient {
 public:
  static constexpr unsigned kDepth = ServiceOptions::kMaxPhysicalInflight;
  static constexpr unsigned kTickets = kDepth + 9;
  bool YieldToForeground() override { return false; }
  Status ClaimReady(const Call&, std::string_view, uint32_t limit, std::vector<ReplicaWork>& out, bool& advanced,
                    WorkClaimWindow* window) override {
    out.clear();
    window->assignment.clear();
    window->packets.clear();
    while (issued < kTickets && out.size() < limit) {
      ReplicaWork w{};
      w.ticket.task_id = issued + 1;
      w.ticket.claim_generation = 1;
      w.target.replica.target = {"node", std::to_string(issued / 2)};
      w.action = DeleteWork{};
      if (!window->Assign(w)) break;
      ++issued;
      out.push_back(std::move(w));
    }
    advanced = !out.empty();
    return {};
  }
  Status ApplyWork(const Call&, const ReplicaWork& w, WorkEvidence&) override {
    const auto task = w.ticket.task_id;
    assert(kytestore_io_current() && kytestore_client_exchange_deadline(task) == 0);
    {
      std::lock_guard lock(mutex);
      if (!active) owner = std::this_thread::get_id();
      assert(std::this_thread::get_id() == owner);
      assert(++active <= kDepth);
      assert(++per_disk[w.target.replica.target.disk_id] <= ServiceOptions::kPhysicalPerDisk);
      progress.notify_all();
    }
    if (task == 1) {
      // A blocking transport dependency must leave the Photon owner free to issue the other 127 packets.
      auto result = kytestore::client::NativeControl::Call([&]() -> Status {
        assert(!kytestore_io_current() && std::this_thread::get_id() != owner);
        std::unique_lock lock(mutex);
        progress.wait(lock, [&] { return released; });
        return {};
      });
      assert(result.ok());
    } else {
      std::unique_lock lock(mutex);
      parked.wait(lock, [&] { return released; });
    }
    assert(kytestore_client_exchange_deadline(0) == task);
    std::lock_guard lock(mutex);
    --active;
    --per_disk[w.target.replica.target.disk_id];
    if (task == 2) throw std::bad_alloc();
    return {};
  }
  Status ReportResults(const Call&, std::span<WorkResult> results) override {
    std::lock_guard lock(mutex);
    for (const auto& r : results) {
      const auto id = r.work.ticket.task_id;
      assert(id && id <= kTickets && !reported[id - 1]);
      assert(r.executed.code == (id == 2 ? KYTESTORE_OUT_OF_MEMORY : KYTESTORE_OK));
      reported[id - 1] = true;
      ++completions;
    }
    progress.notify_all();
    return {};
  }
  Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) override { return {KYTESTORE_UNSUPPORTED}; }
  Status ListReplicaInventory(const Call&, const DiskSession&, uint64_t, std::optional<uint64_t>, uint32_t,
                              InventoryPage&) override {
    return {KYTESTORE_UNSUPPORTED};
  }
  Status InspectTail(const Call&, const ChunkPlan&, uint64_t&) override { return {KYTESTORE_UNSUPPORTED}; }

  unsigned issued = 0, active = 0, completions = 0;
  std::array<bool, kTickets> reported{};
  std::map<std::string, unsigned> per_disk;
  std::thread::id owner;
  std::mutex mutex;
  std::condition_variable progress;
  kytestore::client::CooperativeCondition parked;
  bool released = false;
};

static void InflightContract(unsigned expected_depth) {
  ParkedDisks disks;
  PhysicalExecutor execute(disks);
  ServiceOptions options;
  options.memory_limit_mib = expected_depth * ServiceOptions::kProcessMiBPerSlot;
  PhysicalWorker worker(disks, execute, {1, 1000000}, "depth", options.PhysicalLimits(std::nullopt).inflight, 1000000);
  std::atomic<bool> stop{};
  std::thread pump([&] { worker.Run(stop); });
  std::unique_lock lock(disks.mutex);
  assert(disks.progress.wait_for(lock, std::chrono::seconds(5), [&] { return disks.active == expected_depth; }));
  assert(!disks.completions && execute.Inflight() == expected_depth);
  disks.released = true;
  disks.parked.notify_all();
  disks.progress.notify_all();
  assert(disks.progress.wait_for(lock, std::chrono::seconds(5), [&] { return disks.completions == disks.kTickets; }));
  stop = true;
  lock.unlock();
  pump.join();
  assert(!execute.Inflight() && execute.PeakInflight() == expected_depth);
}
#endif
static void PhysicalMemoryContract() {
  ServiceOptions options;
  constexpr uint64_t mib = 1U << 20;
  assert(options.PhysicalLimits(std::nullopt).inflight == ServiceOptions::PhysicalExecutionCeiling());
  assert(options.PhysicalLimits(511 * mib).inflight == 7);
  assert(options.PhysicalLimits(63 * mib).inflight == 0);
  assert(options.PhysicalLimits(0).inflight == 0);
  options.memory_limit_mib = 512;
  assert(options.PhysicalLimits(UINT64_MAX).inflight == 8);
  auto limits = options.PhysicalLimits(256 * mib);
  assert(limits.memory_mib == 256 && limits.inflight == 4 && limits.cached_disks == 4);
  options.physical_max_inflight = 2;
  limits = options.PhysicalLimits(std::nullopt);
  assert(limits.inflight == 2 && limits.cached_disks == 8);
  options.memory_limit_mib = UINT32_MAX;
  assert(options.PhysicalLimits(UINT64_MAX).cached_disks == ServiceOptions::kMaxPhysicalInflight);
  options.memory_limit_mib = 64;
  assert(options.Valid() && options.PhysicalLimits(std::nullopt).inflight == 1);
  options.memory_limit_mib = 63;
  assert(!options.Valid() && !options.PhysicalLimits(std::nullopt).inflight);
}
#ifdef KYTE_TEST_METASERVER
void ColdDiskContract();
#endif
void SealWorkerContract() {
  PhysicalMemoryContract();
#ifdef KYTE_TEST_METASERVER
  ColdDiskContract();
#endif
#ifdef KYTE_HAS_PHOTON
  InflightContract(ServiceOptions::kMaxPhysicalInflight);
  InflightContract(4);
#endif
  DispatchPlanContract();
  MixedReceiptContract();
  PartialBatchContract();
  Fixture f;
  f.options.claim_lease_us = 1000000;
  f.Restart();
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
  PhysicalWorker worker(service, service.Executor(), f.call, "slow-ms", 3, f.options.claim_lease_us);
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
