#include <cassert>
#include <iostream>
#include <stdexcept>
#include <vector>

#include "chunkserver/handle_cache.h"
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
int Entry(int, char**) {
  HandleCacheTest::Run();
  std::cout << "PASS bounded pinned LRU, cold-open rollback, close failure/exception retry\n";
  return 0;
}
}  // namespace kytestore::tests::spdk_shutdown
