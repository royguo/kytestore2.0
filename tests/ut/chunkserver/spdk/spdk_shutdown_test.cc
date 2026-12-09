#include <cassert>
#include <iostream>
#include <stdexcept>
#include <vector>

#include "chunkserver/handle_cache.h"
#include "protocol/spdk_mapping.h"
#include "service/chunkserver_options.h"
namespace kytestore::tests::spdk_shutdown {
using namespace kyte::v2::local;
class HandleCacheTest {
 public:
  static void Run() {
    HandleCache<int, -1> cache(2);
    using Pin = HandleCache<int, -1>::Pin;
    std::vector<int> closed;
    auto close = [&](uint64_t, int fd) {
      closed.push_back(fd);
      return Result{};
    };
    Pin a, b, c;
    assert(cache.Reserve(1, a, close).ok());
    a.Set(10);
    assert(cache.Reserve(2, b, close).ok());
    b.Set(20);
    assert(cache.Reserve(3, c, close).code == Code::kBusy && cache.Erase(1, close).code == Code::kBusy);
    assert(cache.CloseAll(close).code == Code::kBusy && closed.empty());
    assert(cache.TryPin(1, c));
    a.Reset();
    assert(cache.metrics().pinned == 2);
    c.Reset();
    b.Reset();
    assert(cache.TryPin(1, a));
    a.Reset();  // 2 is now LRU.
    assert(cache.Reserve(3, c, close).ok() && closed == std::vector<int>{20});
    c.Reset();
    assert(cache.metrics().resident == 1);  // Failed open placeholder.
    assert(cache.Reserve(3, c, close).ok());
    c.Set(30);
    c.Reset();
    auto fail = [&](uint64_t id, int fd) {
      assert(id == 1 && fd == 10);
      assert(!cache.TryPin(1, a));
      return Result{Code::kIoError, {}};
    };
    assert(cache.Reserve(4, c, fail).code == Code::kIoError);
    assert(cache.TryPin(1, a));
    a.Reset();
    // An allocation failure while describing a close error must not leave a
    // permanently closing entry, lose the handle, or corrupt the idle list.
    try {
      cache.Reserve(4, c, [](uint64_t, int) -> Result { throw std::bad_alloc(); });
      assert(false);
    } catch (const std::bad_alloc&) {
    }
    assert(cache.metrics().resident == 2 && cache.metrics().close_errors == 2);
    assert(cache.TryPin(3, c));
    c.Reset();
    assert(cache.CloseAll(close).ok() && cache.empty());
    assert(cache.CloseAll(close).ok() && cache.Erase(99, close).ok());
    assert((closed == std::vector<int>{20, 10, 30}));
    assert(cache.metrics().pinned == 0 && cache.metrics().peak == 2);
  }
};
// Keep admission deterministic without allocating a device. A suspended close is simulated by
// running another admission in the callback, on the same owner, before the first close returns.
static void CheckByteAdmission() {
  using Cache = HandleCache<int, -1>;
  using kytestore::memory::GetBudgetSnapshot;
  const auto baseline = GetBudgetSnapshot().external;
  Cache cache(16);
  cache.SetLimit(16, 100);
  auto close = [](uint64_t, int) { return Result{}; };
  auto used = [&] { return GetBudgetSnapshot().external - baseline; };
  Cache::Pin a, b, c;
  assert(cache.Reserve(1, a, close, 50).ok());
  a.Set(1);
  assert(cache.Reserve(2, b, close, 45).ok());
  b.Set(2);
  assert(cache.Reserve(3, c, close, 101).code == Code::kOutOfMemory);
  assert(cache.Reserve(3, c, close, 6).code == Code::kBusy && used() == 95);
  a.Reset();
  auto fail = [](uint64_t, int) { return Result{Code::kIoError, {}}; };
  assert(cache.Grow(b, 90, fail).code == Code::kIoError && used() == 95);
  assert(cache.Grow(b, 90, close).ok() && cache.metrics().evictions == 1 && used() == 90);
  assert(cache.Reserve(3, c, close, 10).ok() && used() == 100);
  c.Reset();  // Backend open failed before publishing the handle.
  assert(used() == 90 && cache.metrics().resident == 1);
  b.Reset();
  auto overlapping = [&](uint64_t, int) {
    assert(cache.Reserve(4, a, close, 10).ok());
    a.Set(4);
    return Result{};
  };
  assert(cache.Reserve(3, c, overlapping, 95).code == Code::kBusy && used() == 10);
  a.Reset();
  assert(cache.Reserve(3, c, close, 95).ok() && used() == 95);
  c.Set(3);
  c.Reset();
  assert(cache.CloseAll(close).ok() && used() == 0);
  assert(cache.metrics().estimated_bytes == 0 && cache.metrics().byte_limit == 100);
}

static void CheckProcessBudgetAdmission() {
  using namespace kytestore::memory;
  using Cache = HandleCache<int, -1>;
  constexpr size_t charge = 1U << 20;
  Cache cache(32);
  cache.SetLimit(32, charge * 4);
  auto close = [](uint64_t, int) { return Result{}; };
  Cache::Pin first, second;
  const auto before = GetBudgetSnapshot();
  assert(SetBudgetLimit(before.used + charge + 4096));
  assert(cache.Reserve(1, first, close, charge).ok());
  first.Set(1);
  assert(cache.Reserve(2, second, close, charge).code == Code::kOutOfMemory);
  first.Reset();
  assert(cache.Reserve(2, second, close, charge).ok() && cache.metrics().evictions == 1);
  second.Reset();
  assert(GetBudgetSnapshot().external == before.external && SetBudgetLimit(before.limit));
}
static void CheckFullDiskSlotCount() {
  using Cache = HandleCache<int, -1>;
  SpdkChunkOptions options;
  const auto slots = options.handles.max_open_handles;
  Cache cache(slots);
  cache.SetLimit(slots, options.handle_cache_bytes);
  uint64_t evicted = 0;
  auto close = [&](uint64_t key, int) {
    evicted = key;
    return Result{};
  };
  constexpr size_t charge = 2U << 10;
  for (uint32_t id = 1; id <= slots; ++id) {
    Cache::Pin pin;
    assert(cache.Reserve(id, pin, close, charge).ok());
    pin.Set(id);
  }
  assert(!evicted && cache.metrics().resident == 131072);
  Cache::Pin pin;
  assert(cache.Reserve(slots + 1, pin, close, charge).ok());
  assert(evicted == 1 && cache.metrics().resident == slots && cache.metrics().estimated_bytes == slots * charge);
  pin.Reset();
  assert(cache.CloseAll(close).ok() && cache.metrics().estimated_bytes == 0);
}
static void RestartAfterPartialClose() {
  using Cache = HandleCache<int, -1, ChunkObjectKey>;
  Cache cache(3);
  const ChunkObjectKey original{31, 0}, replacement{31, 191}, unrelated{42, 0};
  int fd = 0;
  for (const auto key : {original, replacement, unrelated}) {
    Cache::Pin lease;
    assert(cache.Reserve(key, lease, [](auto, auto) -> Result { std::abort(); }).ok());
    lease.Set(++fd);
  }
  std::vector<int> closed;
  auto confirmed = [&](ChunkObjectKey, int handle) -> Result {
    closed.push_back(handle);
    return {};
  };
  auto refused = [&](ChunkObjectKey key, int handle) -> Result {
    if (key != replacement) return confirmed(key, handle);
    Cache::Pin other;
    assert(!cache.TryPin(key, other) && cache.Erase(key, confirmed).code == Code::kBusy);
    return {Code::kIoTimeout, "close not acknowledged"};
  };
  assert(cache.CloseAll(refused).code == Code::kIoTimeout && closed == std::vector<int>{1});
  Cache::Pin recovered;
  assert(!cache.TryPin(original, recovered) && cache.TryPin(replacement, recovered) && recovered.get() == 2);
  auto owner = std::move(recovered);
  assert(recovered.get() == -1 && cache.CloseAll(confirmed).code == Code::kBusy);
  owner.Reset();
  assert(cache.CloseAll(confirmed).ok() && (closed == std::vector<int>{1, 2, 3}));
  assert(cache.empty() && cache.metrics().close_errors == 1 && cache.metrics().pinned == 0);
}

static void MappingIdentityChecksums() {
  uint64_t id = 0, uid = 0;
  const auto good = SpdkMappingFormat::Encode(UINT64_MAX, 17);
  for (size_t i = 0; i < good.size(); ++i) {
    auto damaged = good;
    damaged[i] ^= 1;
    assert(!SpdkMappingFormat::Decode(damaged.data(), id, uid));
  }
  const auto unbound = SpdkMappingFormat::Encode(31, 0);
  assert(!SpdkMappingFormat::Decode(unbound.data(), id, uid));
  assert(SpdkMappingFormat::Decode(good.data(), id, uid) && id == UINT64_MAX && uid == 17);
}
int Entry(int, char**) {
  CheckByteAdmission();
  CheckProcessBudgetAdmission();
  CheckFullDiskSlotCount();
  RestartAfterPartialClose();
  MappingIdentityChecksums();
  HandleCacheTest::Run();
  std::cout << "PASS bounded pinned LRU, cold-open rollback, close failure/exception retry\n";
  return 0;
}
}  // namespace kytestore::tests::spdk_shutdown
