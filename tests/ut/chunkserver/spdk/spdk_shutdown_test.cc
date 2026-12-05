#include <cassert>
#include <iostream>
#include <stdexcept>
#include <vector>

#include "chunkserver/handle_cache.h"
#include "protocol/spdk_mapping.h"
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
    cache.Prepare(1, a);
    a.Set(10);
    cache.Prepare(2, b);
    b.Set(20);
    assert(cache.MakeRoom(close).code == Code::kBusy && cache.Erase(1, close).code == Code::kBusy);
    assert(cache.CloseAll(close).code == Code::kBusy && closed.empty());
    assert(cache.TryPin(1, c));
    a.Reset();
    assert(cache.metrics().pinned == 2);
    c.Reset();
    b.Reset();
    assert(cache.TryPin(1, a));
    a.Reset();  // 2 is now LRU.
    assert(cache.MakeRoom(close).ok() && closed == std::vector<int>{20});
    cache.Prepare(3, c);
    c.Reset();
    assert(cache.metrics().resident == 1);  // Failed open placeholder.
    cache.Prepare(3, c);
    c.Set(30);
    c.Reset();
    auto fail = [&](uint64_t id, int fd) {
      assert(id == 1 && fd == 10);
      assert(!cache.TryPin(1, a));
      return Result{Code::kIoError, {}};
    };
    assert(cache.MakeRoom(fail).code == Code::kIoError);
    assert(cache.TryPin(1, a));
    a.Reset();
    // An allocation failure while describing a close error must not leave a
    // permanently closing entry, lose the handle, or corrupt the idle list.
    try {
      cache.MakeRoom([](uint64_t, int) -> Result { throw std::bad_alloc(); });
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
static void RestartAfterPartialClose() {
  using Cache = HandleCache<int, -1, ChunkObjectKey>;
  Cache cache(3);
  const ChunkObjectKey original{31, 0}, replacement{31, 191}, unrelated{42, 0};
  int fd = 0;
  for (const auto key : {original, replacement, unrelated}) {
    Cache::Pin lease;
    cache.Prepare(key, lease);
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
  RestartAfterPartialClose();
  MappingIdentityChecksums();
  HandleCacheTest::Run();
  std::cout << "PASS bounded pinned LRU, cold-open rollback, close failure/exception retry\n";
  return 0;
}
}  // namespace kytestore::tests::spdk_shutdown
