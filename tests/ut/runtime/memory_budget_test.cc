#include "common/memory_budget.h"

#include <array>
#include <atomic>
#include <cassert>
#include <cstring>
#include <iostream>
#include <thread>

#include "chunkserver/local_chunk.h"
#include "common/memory/instance_budget.h"
#include "ut/common/chunk_instance.h"

namespace kytestore::tests::memory_budget {
using namespace kytestore::memory;
using namespace kyte::v2::local;
class ThrowFS final : public ChunkFS {
 public:
  std::array<Page, 2> pages{};
  bool throw_read = false, throw_write = false;
  Result Create(ChunkObjectKey, ChunkCreateProfile, uint64_t) override { return {}; }
  Result ReadPage(ChunkObjectKey, uint64_t index, Page& out, IoTrace* = nullptr) override {
    if (throw_read) throw std::bad_alloc();
    out = pages.at(index);
    return {};
  }
  Result WritePage(ChunkObjectKey, uint64_t index, const Page& data, IoTrace* = nullptr) override {
    pages.at(index) = data;
    if (throw_write) throw std::bad_alloc();
    return {};
  }
};
static void TransferLeaseAtLimit() {
  InstanceBudget first(UINT64_MAX), second(7);
  InstanceBudget::Lease large(first), small(second);
  large.Grow(UINT64_MAX - 1);
  auto remainder = large.Sibling();
  assert(remainder.TryGrow(1) && first.Used() == UINT64_MAX);
  assert(!large.TryGrow(1) && first.Rejections() == 1 && large.Size() == UINT64_MAX - 1);
  small.Grow(7);
  small = std::move(remainder);
  assert(second.Used() == 0 && small.Size() == 1 && remainder.Size() == 0);
  assert(!small.TryGrow(UINT64_MAX) && first.Used() == UINT64_MAX);
  large.Reset();
  assert(small.TryGrow(UINT64_MAX - 1) && first.Used() == UINT64_MAX);
  small.Reset();
  small.Reset();
  assert(first.Used() == 0 && first.Rejections() == 2);
  InstanceBudget::Lease recovered(second);
  assert(recovered.TryGrow(7) && !recovered.TryGrow(1) && second.Used() == 7);
}
int Entry(int, char**) {
  TransferLeaseAtLimit();
  assert(SetBudgetLimit(0));
  const auto initial = GetBudgetSnapshot();
  void* block = ::operator new(32768, std::align_val_t(4096));
  std::memset(block, 42, 32768);
  assert(GetBudgetSnapshot().heap >= initial.heap + 32768);
  std::thread release([&] { ::operator delete(block, std::align_val_t(4096)); });
  release.join();
  const auto base = GetBudgetSnapshot();
  assert(SetBudgetLimit(base.used + 65536));
  Reservation external;
  assert(external.Acquire(32768));
  assert(GetBudgetSnapshot().external == base.external + 32768);
  bool failed = false;
  try {
    auto* p = ::operator new(65536);
    ::operator delete(p);
  } catch (const std::bad_alloc&) {
    failed = true;
  }
  assert(failed);
  assert(::operator new(65536, std::nothrow) == nullptr);
  assert(!SetBudgetLimit(1));
  external.Reset();
  block = ::operator new(32768);
  ::operator delete(block);
  assert(GetBudgetSnapshot().used <= base.used + 65536);
  assert(GetBudgetSnapshot().rejected >= base.rejected + 2);
  assert(SetBudgetLimit(0));
  {
    std::atomic<bool> start{false};
    std::atomic<unsigned> successful{0}, denied{0}, attempted{0};
    std::array<std::thread, 4> workers;
    for (auto& worker : workers)
      worker = std::thread([&] {
        while (!start.load(std::memory_order_acquire)) std::this_thread::yield();
        void* first = ::operator new(65536, std::nothrow);
        if (first)
          ++successful;
        else
          ++denied;
        ++attempted;
        while (attempted.load() < 4) std::this_thread::yield();
        ::operator delete(first);
        for (unsigned i = 0; i < 1000; ++i) {
          void* p = ::operator new(65536, std::nothrow);
          if (p) {
            ++successful;
            std::memset(p, 1, 65536);
            std::this_thread::yield();
            ::operator delete(p);
          } else
            ++denied;
        }
      });
    const auto running = GetBudgetSnapshot();
    assert(SetBudgetLimit(running.used + 70000));
    start.store(true, std::memory_order_release);
    for (auto& worker : workers) worker.join();
    assert(successful > 0 && denied > 0 && GetBudgetSnapshot().used <= running.used + 70000);
    assert(SetBudgetLimit(0));
  }
  {
    ThrowFS fs;
    LocalChunkStore store(fs);
    assert(store.Create(1).ok());
    assert(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, std::string(kPayloadBytes, 'x')).ok());
    std::string output;
    fs.throw_read = true;
    assert(store.Read(1, 0, 1, output).code == Code::kOutOfMemory && output.empty());
    fs.throw_read = false;
    assert(store.Read(1, 0, 1, output).ok() && output == "x");
    fs.throw_write = true;
    const auto uncertain = store.Append(1, kytestore::tests::ObservedUid(store, 1), kPayloadBytes, "y");
    assert(uncertain.code == Code::kOutcomeUnknown && uncertain.cause == Code::kOutOfMemory);
    assert(store.Read(1, 0, 1, output).ok() && output == "x");
    assert(store.Append(1, kytestore::tests::ObservedUid(store, 1), kPayloadBytes, "y").code == Code::kConflict);
    assert(store.Create(2).ok());
  }
  std::cout << "PASS unified heap/external budget, aligned/cross-thread free, recoverable read OOM, per-chunk "
               "uncertain write hold\n";
  return 0;
}
}  // namespace kytestore::tests::memory_budget
