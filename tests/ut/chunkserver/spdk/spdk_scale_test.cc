#include <photon/photon.h>
#include <photon/thread/thread11.h>

#include <cassert>
#include <iostream>

#include "chunkserver/spdk_chunk.h"
namespace kytestore::tests::spdk_scale {
using namespace kyte::v2::local;
class WaitingRead {
 public:
  PhotonSpdkChunkFS* fs = nullptr;
  uint64_t id = 0;
  void Run() {
    Page page{};
    assert(fs->ReadPage(id, 0, page).ok() && page[0] == std::byte(id));
  }
};
int Entry(int, char**) {
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  {
    SpdkChunkOptions options;
    options.device_bytes = 48ULL << 20;
    options.chunk_bytes = 1ULL << 20;
    options.handles.max_open_handles = 4;
    options.max_inflight_io = 1;
    MetadataBudget metadata({33, 1ULL << 20});
    PhotonSpdkChunkFS fs(&metadata);
    assert(fs.Initialize(options).ok());
    const auto empty_handles = fs.GetIoResources().handles;
    assert(empty_handles.byte_limit == options.handle_cache_bytes && empty_handles.estimated_bytes == 0);
    // Fixed 1 MiB Chunks must not consume an extra extent metadata page each.
    for (uint64_t id = 1; id <= 32; ++id) assert(fs.Create(id, {fs.LogicalCapacity(), true}, id).ok());
    MemoryLocalKV kv(0, &metadata);
    ChunkState state;
    state.options = {fs.LogicalCapacity(), true};
    for (uint64_t id = 1; id <= 32; ++id) {
      state.unique_id = id;
      assert(kv.Put(id, state).ok());
    }
    RecoveryStats recovery;
    assert(fs.Recover(kv, recovery).ok());
    assert(recovery.empty_fast_paths == 32 && recovery.pages == 32 * 4);
    assert(fs.GetIoResources().handles.resident <= 4 && fs.GetIoResources().handles.peak == 4);
    std::cout << "empty_chunks=32 recovery_physical_pages=" << recovery.pages
              << " fast_paths=" << recovery.empty_fast_paths << " handle_peak=" << fs.GetIoResources().handles.peak
              << "\n";
    Page page{};
    for (uint64_t id = 1; id <= 32; ++id) {
      page[0] = std::byte(id);
      assert(fs.WritePage(id, 0, page).ok());
      Page read{};
      assert(fs.ReadPage(id, 0, read).ok() && read == page);
    }
    for (uint64_t id = 1; id <= 32; ++id) {
      Page read{};
      assert(fs.ReadPage(id, 0, read).ok());
      assert(read[0] == std::byte(id));
    }
    assert(fs.GetIoResources().handles.evictions >= 60);
    const auto before_growth = fs.GetIoResources().handles.estimated_bytes;
    assert(fs.EnsureLength(32, 3ULL << 20).ok());
    assert(fs.GetIoResources().handles.estimated_bytes > before_growth);
    // Pins must survive a DMA wait and IO completion; pressure rejects a cold
    // open instead of closing a handle still borrowed by a suspended coroutine.
    PageBuffer held;
    assert(fs.AcquirePages(1, held).ok());
    std::array<WaitingRead, 4> waiting;
    std::array<photon::join_handle*, 4> threads;
    for (size_t i = 0; i < 4; ++i) {
      waiting[i] = {&fs, i + 1};
      threads[i] = photon::thread_enable_join(photon::thread_create11(&WaitingRead::Run, &waiting[i]));
    }
    while (fs.GetIoResources().dma_wait.depth != 4) photon::thread_yield();
    assert(fs.GetIoResources().handles.pinned == 4 && fs.Create(99).code == Code::kBusy);
    assert(fs.Delete(1).code == Code::kBusy && fs.Close().code == Code::kConflict);
    held.Reset();
    for (auto* thread : threads) photon::thread_join(thread);
    assert(fs.GetIoResources().handles.pinned == 0);
    assert(fs.Create(99).ok() && fs.Delete(99).ok());
    assert(metadata.Snapshot().locators == 32 && fs.Create(100).ok());
    assert(fs.Create(101).code == Code::kMetadataLimitExceeded && metadata.Snapshot().locators == 33);
    assert(fs.Delete(100).ok());
    for (uint64_t id = 1; id <= 32; ++id) assert(fs.Delete(id).ok());
    assert(fs.GetIoResources().handles.resident == 0 && fs.GetIoResources().handles.estimated_bytes == 0);
    assert(fs.Close().ok());
    assert(metadata.Snapshot().locators == 0 && kv.Metadata().records == 32);
  }
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::spdk_scale
