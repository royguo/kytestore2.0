#include <algorithm>
#include <cassert>
#include <random>

#include "descriptor.h"
#include "shard/ownership.h"
#include "shard/plan.h"
#include "suites.h"

namespace kytestore::kitecache::tests {
static void ElectionMatrix() {
  // Enumerate every live/vacant combination. Every bucket must have exactly one holder when any
  // writer remains. A non-vacant modulo role retains its own keys during a neighbor's failure.
  Plan plan;
  for (unsigned shards = 1; shards <= 9; ++shards) {
    KiteCacheOptions options;
    options.shard_count = shards;
    options.bucket_count = shards * 9 + 2;
    std::vector<uint64_t> writers(shards);
    for (unsigned mask = 0; mask < 1u << shards; ++mask) {
      for (unsigned i = 0; i < shards; ++i) writers[i] = mask & (1u << i) ? 731 + i : 0;
      plan.Place(writers);
      std::vector<uint32_t> visits(options.bucket_count);
      for (unsigned shard = 0; shard < shards; ++shard) {
        const auto held = plan.Select(options, shard);
        assert(std::is_sorted(held.begin(), held.end()));
        if (!writers[shard]) assert(held.empty());
        for (uint32_t id : held) {
          assert(id < options.bucket_count && plan.Route(id, shards) == shard);
          if (writers[id % shards]) assert(id % shards == shard);
          ++visits[id];
        }
      }
      for (auto n : visits) assert(n == (mask ? 1u : 0u));
      assert(plan.Select(options, shards).empty());
    }
  }
}

static void StableHash() {
  std::mt19937_64 rng(0xda79);
  for (int n = 0; n < 4096; ++n) {
    std::string key(rng() % 256, '\0');
    uint64_t expected = 14695981039346656037ULL;
    for (char& ch : key) {
      ch = static_cast<char>(rng());
      expected ^= static_cast<unsigned char>(ch);
      expected *= 1099511628211ULL;
    }
    for (auto count : {1u, 3u, 65535u, UINT32_MAX}) assert(KiteCache::BucketForKey(key, count) == expected % count);
  }
}

static void DescriptorLimits() {
  KiteCacheOptions base;
  base.capacity_bytes = UINT64_MAX;
  base.shard_count = UINT16_MAX;
  base.bucket_count = UINT32_MAX;
  base.peer.advertise_ipv4 = 0x7f000001;
  base.namespace_id = 0;
  TopologyScope scope{};
  for (uint16_t count : {0, 1, 2, 3, 10, 64}) {
    auto local = base;
    local.replica_count = count;
    assert(Descriptor::Prepare(local, scope).ok());
    assert(scope.namespace_id == 1 && scope.group == "kitecache" && scope.shard_count == UINT16_MAX);
    assert(local.replica_count == (count ? count : 1));
    assert(Descriptor::Prepare(local, scope).ok());
  }
  for (auto type : {ReplicaType::EcAw, ReplicaType::EcUaw}) {
    auto local = base;
    local.replica_type = type;
    assert(Descriptor::Prepare(local, scope).ok());
    assert(local.ec.data_units == 8 && local.ec.parity_units == 3 && !local.replica_count);
    local.replica_count = 1;
    assert(Descriptor::Prepare(local, scope).code == KYTESTORE_INVALID_ARGUMENT);
  }
  auto local = base;
  local.memtable_bytes = 64ULL << 30;
  local.max_memory_bytes = local.memtable_bytes * 2;
  local.sst_bytes = local.memtable_bytes;
  local.l0_file_trigger = UINT16_MAX;
  local.compaction_threads = 128;
  assert(Descriptor::Prepare(local, scope).ok());
  --local.max_memory_bytes;
  assert(Descriptor::Prepare(local, scope).code == KYTESTORE_INVALID_ARGUMENT);
}

void PlacementTests() {
  ElectionMatrix();
  StableHash();
  DescriptorLimits();
  LeaseWindow lease(900);
  for (uint64_t i = 1; i < 200; ++i) {
    const uint64_t start = i * 10000;
    lease.Begin(start);
    assert(lease.Live(start + 799));
    assert(!lease.Extend(start + 10, start + 800));
    assert(!lease.Live(start + 1));
    lease.Begin(start + 1000);
    lease.Revoke();
    assert(!lease.Extend(start + 1100, start + 1101) && !lease.Live(start + 1101));
  }
}
}  // namespace kytestore::kitecache::tests
