#include <algorithm>
#include <barrier>
#include <cassert>
#include <thread>

#include "metaserver_fixture.h"

namespace kytestore::tests::metaserver_placement {
using namespace meta_fixture;
using kyte::root::LiveDisk;
using Disks = std::vector<LiveDisk>;

Disks Directory(unsigned nodes, unsigned per_node) {
  Disks disks;
  for (unsigned i = 0; i < nodes * per_node; ++i)
    disks.push_back({std::to_string(i / per_node), std::to_string(1000 + i), {"127.0.0.1", uint16_t(2000 + i)}, i + 1});
  return disks;
}

void Selection() {
  auto disks = Directory(4, 2);
  auto unavailable = Directory(3, 1);
  unavailable[0].accepts_new_groups = false;
  unavailable[1].remaining_lease_us = 0;
  unavailable[2].session = 0;
  disks.insert(disks.end(), unavailable.begin(), unavailable.end());
  const PlacementPolicy policy(disks);
  std::reverse(disks.begin(), disks.end());
  const PlacementPolicy reversed(std::move(disks));
  Disks plan, again;
  unsigned roles[4][8]{};
  for (unsigned operation = 1; operation <= 4096; ++operation) {
    const auto seed = PlacementPolicy::Seed({91, 15}, {17, operation});
    assert(policy.Select(4, seed, plan).ok() && reversed.Select(4, seed, again).ok());
    std::set<std::string> nodes;
    for (size_t i = 0; i < plan.size(); ++i) {
      assert(plan[i].disk_id == again[i].disk_id && nodes.insert(plan[i].node_id).second);
      ++roles[i][plan[i].session - 1];
    }
    assert(plan.size() == 4);
  }
  for (const auto& role : roles)
    for (auto hits : role) assert(hits > 380 && hits < 650);
  auto shortage = policy.Select(5, 0, plan);
  assert(shortage.code == KYTESTORE_UNAVAILABLE && plan.empty());
  assert(shortage.message.find("available nodes=4, eligible disks=8") != std::string::npos);
  assert(policy.Select(0, 1, plan).code == KYTESTORE_INVALID_ARGUMENT);
  assert(policy.Select(ReadMapInfo::kMaxSlots + 1, 1, plan).code == KYTESTORE_INVALID_ARGUMENT);

  auto skewed = Directory(1, 4);
  skewed.front().node_id = "second";
  const PlacementPolicy weighted(std::move(skewed));
  unsigned heavy = 0;
  for (unsigned seed = 0; seed < 4096; ++seed) {
    assert(weighted.Select(2, seed, plan).ok() && plan[0].node_id != plan[1].node_id);
    heavy += plan[0].node_id == "0";
  }
  assert(heavy > 2850 && heavy < 3280);
  const PlacementPolicy wide(Directory(70, 2));
  assert(wide.Select(ReadMapInfo::kMaxSlots, 42, plan).ok());
  std::set<std::string> nodes;
  for (const auto& d : plan) assert(nodes.insert(d.node_id).second);
  assert(nodes.size() == ReadMapInfo::kMaxSlots);
}

void DirectoryRefresh() {
  Faults faults;
  RootClient root(faults);
  constexpr auto nodes = kyte::root::DiskPage::kMaxEntries + 6;
  root.disks = Directory(nodes, 2);
  PlacementDirectory cache(root, 5'000'000);
  const Call call{7, 1'000'000};
  assert(!cache.Cached(1) && !root.list_calls);
  std::barrier gate(8);
  std::vector<std::thread> threads;
  for (unsigned i = 0; i < 8; ++i) {
    threads.emplace_back([&] {
      gate.arrive_and_wait();
      std::shared_ptr<const PlacementPolicy> view;
      assert(cache.Get(call, 64, view).ok() && view->NodeCount() == nodes);
    });
  }
  for (auto& t : threads) t.join();
  assert(root.list_calls == 3);
  std::shared_ptr<const PlacementPolicy> view;
  assert(cache.Refresh(call).ok() && cache.Get(call, 14, view).ok() && root.list_calls == 3);
  assert(cache.Cached(nodes) == view && !cache.Cached(nodes + 1) && root.list_calls == 3);
  Disks plan;
  assert(view->Select(14, 42, plan).ok());
  const auto stable = view;
  faults.Once("ms.rs.list_next", KYTESTORE_UNAVAILABLE);
  PlacementDirectory cold(root, 5'000'000);
  assert(cold.Get(call, 2, view).code == KYTESTORE_UNAVAILABLE && !view);
  assert(cold.Get(call, 2, view).code == KYTESTORE_UNAVAILABLE && root.list_calls == 5);
  assert(cache.Get(call, 5, view).ok() && view == stable && root.list_calls == 5);

  root.disks = Directory(2, 1);
  root.disks[0].remaining_lease_us = 20'000;
  PlacementDirectory expiring(root, 5'000'000);
  assert(expiring.Get(call, 2, view).ok() && view->NodeCount() == 2);
  const auto pinned = view;
  const auto fetches = root.list_calls.load();
  root.disks[0].accepts_new_groups = false;
  std::this_thread::sleep_for(std::chrono::milliseconds(30));
  assert(!expiring.Cached(1) && root.list_calls == fetches);
  assert(expiring.Get(call, 2, view).ok());
  assert(pinned != view && pinned->NodeCount() == 2 && expiring.Cached(1) == view && !expiring.Cached(2));
  assert(view->Select(2, 1, plan).code == KYTESTORE_UNAVAILABLE);
  assert(view->Select(1, 1, plan).ok() && plan.front().disk_id == root.disks.back().disk_id);
}

int Entry(int, char**) {
  Selection();
  DirectoryRefresh();
  return 0;
}
}  // namespace kytestore::tests::metaserver_placement
