#include <photon/photon.h>
#include <photon/thread/thread11.h>

#include <cassert>
#include <iostream>

#include "chunkserver/spdk_chunk.h"
#include "common/fault_injection.h"
#include "ut/common/chunk_instance.h"
namespace kytestore::tests::spdk_fault {
using namespace kyte::v2::local;
void Check(const Result& r) {
  if (!r.ok()) {
    std::cerr << r.message << '\n';
    std::abort();
  }
}
class Lifecycle : public ChunkLifecycle {
  uint64_t chunk_journal_sn = 0;
  Result PhysicalDelete(uint64_t, uint64_t) override {
    ++chunk_journal_sn;
    return {};
  }
  Result Persist(uint64_t, ChunkState& state) override {
    state.chunk_journal_sn = ++chunk_journal_sn;
    return {};
  }
};
class HandleConcurrency {
 public:
  static void Run(PhotonSpdkChunkFS& fs) {
    const ChunkCreateProfile thin{kPayloadBytes, false};
    Check(fs.Create(750, thin));
    Check(fs.Create(751, thin));
    kytestore::fault::Configure(750, {{"spdk.handle_close_delay", 1000000, 0, 1, Code::kIoTimeout, 80000}});
    auto* first = photon::thread_enable_join(photon::thread_create11([&] { Check(fs.Create(752, thin)); }));
    while (!kytestore::fault::Snapshot().front().hits) photon::thread_yield();
    // The victim and target are both reserved while the first close is suspended.
    assert(fs.Delete(750).code == Code::kBusy && fs.Delete(752).code == Code::kBusy);
    assert(fs.Create(752, thin).code == Code::kBusy && fs.Close().code == Code::kConflict);
    Page page{};
    auto* reader = photon::thread_enable_join(photon::thread_create11([&] { Check(fs.ReadPage(750, 0, page)); }));
    Check(fs.Create(753, thin));
    photon::thread_join(first);
    photon::thread_join(reader);
    assert(fs.GetIoResources().handles.peak == 2);
    kytestore::fault::Reset();

    // Concurrent readers of a known cold handle share one physical open.
    Check(fs.Create(754, thin));
    Check(fs.Create(755, thin));
    kytestore::fault::Configure(751, {{"spdk.handle_open_delay", 1000000, 0, 1, Code::kIoTimeout, 150000}});
    std::array<photon::join_handle*, 8> readers;
    for (auto& thread : readers)
      thread = photon::thread_enable_join(photon::thread_create11([&] {
        Page zero{};
        Page read{};
        Check(fs.ReadPage(750, 0, read));
        assert(read == zero);
      }));
    while (!kytestore::fault::Snapshot().front().hits) photon::thread_yield();
    const auto before = fs.stats().submissions;
    const auto expired = fs.ReadPages(750, 0, {&page, 1}, nullptr, IoDeadline(15000));
    assert(expired.code == Code::kDeadlineExceeded && expired.data_io_not_started && fs.stats().submissions == before);
    for (auto* thread : readers) photon::thread_join(thread);
    assert(kytestore::fault::Snapshot().front().calls == 1);
    kytestore::fault::Reset();

    std::vector<PageBuffer> held(fs.GetIoResources().dma_capacity);
    for (auto& lease : held) Check(fs.AcquirePages(1, lease));
    const auto queued = fs.ReadPages(750, 0, {&page, 1}, nullptr, IoDeadline(15000));
    assert(queued.code == Code::kDeadlineExceeded && queued.data_io_not_started);
    const auto resources = fs.GetIoResources();
    assert(resources.dma_wait.depth == 0 && resources.dma_live == held.size() && resources.handles.pinned == 0);
    held.clear();
    Check(fs.ReadPage(750, 0, page));
    for (uint64_t id = 750; id <= 755; ++id) Check(fs.Delete(id));
  }
};
int Entry(int, char**) {
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  {
    SpdkChunkOptions options;
    options.device_bytes = 48ULL << 20;
    options.chunk_bytes = 1ULL << 20;
    options.handles.max_open_handles = 2;
    PhotonSpdkChunkFS fs;
    Check(fs.Initialize(options));
    MemoryLocalKV kv;
    LocalChunkStore store(kv, fs, fs.LogicalCapacity());
    Lifecycle lifecycle;
    store.SetLifecycle(&lifecycle);
    const std::string base(3 * kPayloadBytes + 17, 'a');
    uint64_t uid = 0;
    Check(store.Create(99, {}, &uid));
    Check(store.Append(99, uid, 0, base));
    assert(store.SyncChunk(99, uid + 1, base.size()).code == Code::kConflict);
    assert(store.SyncChunk(99, uid, base.size() - 1).code == Code::kOffsetMismatch);
    kytestore::fault::Configure(99, {{"chunk.sync_data", 1000000, 0, 1, Code::kIoTimeout}});
    assert(store.SyncChunk(99, uid, base.size()).code == Code::kIoTimeout);
    assert(kytestore::fault::Snapshot().front().hits == 1);
    kytestore::fault::Reset();
    assert(store.SyncChunk(99, uid, base.size()).code == Code::kUnsupported);
    Check(store.Append(99, uid, base.size(), "still writable"));
    uint64_t id = 100;
    for (const std::string site : {"spdk.acquire", "spdk.write", "spdk.write_complete", "spdk.read", "spdk.create",
                                   "spdk.delete", "spdk.trim"}) {
      Check(store.Create(++id));
      Check(store.Append(id, kytestore::tests::ObservedUid(store, id), 0, base));
      if (site == "spdk.trim") Check(store.Seal(id, kytestore::tests::ObservedUid(store, id), 111));
      kytestore::fault::Configure(id, {{site, 1000000, 0, 1, Code::kIoTimeout}});
      Result r;
      std::string out;
      if (site == "spdk.read")
        r = store.Read(id, 0, base.size(), out);
      else if (site == "spdk.create")
        r = store.Create(1000 + id);
      else if (site == "spdk.delete") {
        Check(store.Delete(id, ObservedUid(store, id)));
        r = store.ReclaimDeleted(id);
      } else if (site == "spdk.trim")
        r = store.Trim(id, ObservedUid(store, id), kPayloadBytes, kPayloadBytes);
      else
        r = store.Append(id, kytestore::tests::ObservedUid(store, id), base.size(),
                         std::string(2 * kPayloadBytes, 'b'));
      const auto stats = kytestore::fault::Snapshot();
      assert(stats[0].hits == 1);
      if (site == "spdk.write_complete")
        assert(r.code == Code::kOutcomeUnknown && r.cause == Code::kIoTimeout);
      else
        assert(r.code == Code::kIoTimeout);
      kytestore::fault::Reset();
      ChunkInfo info;
      Check(store.GetInfo(id, info));
      if (site == "spdk.write" || site == "spdk.write_complete") {
        assert(info.Status() == KYTESTORE_CHUNK_WRITABLE && info.length == base.size());
        assert(bool(info.recovery_flags & KYTESTORE_WRITE_RECOVERY_REQUIRED) == (site == "spdk.write_complete"));
        Check(store.Read(id, 0, base.size(), out));
        assert(out == base);
        const auto retry = store.Append(id, kytestore::tests::ObservedUid(store, id), base.size(), "retry");
        assert(retry.code == (site == "spdk.write_complete" ? Code::kConflict : Code::kOk));
      }
      if (site == "spdk.read" || site == "spdk.trim") {
        assert(info.Status() == KYTESTORE_CHUNK_BROKEN_NOT_AVAILABLE && info.length == base.size());
        assert(store.Read(id, 0, base.size(), out).code == Code::kChunkBroken && out.empty());
        assert(store.Append(id, kytestore::tests::ObservedUid(store, id), base.size(), "retry").code ==
               Code::kChunkBroken);
      }
      if (site == "spdk.delete") {
        assert(info.Status() == KYTESTORE_CHUNK_LOGICAL_DELETED);
        Check(store.ReclaimDeleted(id));
      }
      if (site == "spdk.create") {
        Check(store.Create(1000 + id));
        Check(store.Read(id, 0, base.size(), out));
        assert(out == base);
      }
    }
    // Cold handle failures must preserve ownership and release placeholders.
    Check(fs.Create(500));
    Check(fs.Create(501));
    kytestore::fault::Configure(400, {{"spdk.handle_close", 1000000, 0, 1, Code::kIoTimeout}});
    assert(fs.Create(502).code == Code::kIoTimeout);
    assert(fs.GetIoResources().handles.resident == 2 && fs.GetIoResources().handles.close_errors == 1);
    kytestore::fault::Reset();
    Check(fs.Create(502));
    kytestore::fault::Configure(401, {{"spdk.handle_open", 1000000, 0, 1, Code::kIoTimeout}});
    Page page{};
    assert(fs.ReadPage(501, 0, page).code == Code::kIoTimeout);
    assert(fs.GetIoResources().handles.pinned == 0);
    kytestore::fault::Reset();
    Check(fs.ReadPage(500, 0, page));
    const auto submitted = fs.stats().submissions;
    kytestore::fault::Configure(402, {{"spdk.write", 1000000, 0, 1, Code::kIoTimeout}});
    assert(fs.WritePage(500, 0, page).code == Code::kIoTimeout);
    assert(fs.stats().submissions == submitted);  // The injected failure precedes data submission.
    kytestore::fault::Reset();
    Check(fs.WritePage(500, 0, page));
    const std::string full_page(kPayloadBytes, 'h');
    uint64_t next = 600;
    for (const std::string operation : {"read", "append", "seal"}) {
      for (const std::string site : {"spdk.handle_close", "spdk.handle_open"}) {
        const auto target = next, victim = next + 1;
        for (unsigned i = 0; i < 3; ++i, ++next) {
          Check(store.Create(next, {2 * kPayloadBytes, false}));
          Check(store.Append(next, kytestore::tests::ObservedUid(store, next), 0, full_page));
        }
        kytestore::fault::Configure(target, {{site, 1000000, 0, 1, Code::kIoTimeout}});
        std::string output;
        const auto result =
            operation == "read" ? store.Read(target, 0, full_page.size(), output)
            : operation == "append"
                ? store.Append(target, kytestore::tests::ObservedUid(store, target), full_page.size(), full_page)
                : store.Seal(target, kytestore::tests::ObservedUid(store, target), 123);
        assert(result.code == Code::kIoTimeout && result.data_io_not_started);
        assert(kytestore::fault::Snapshot()[0].hits == 1);
        kytestore::fault::Reset();
        const auto failed = site == "spdk.handle_close" ? victim : target;
        const auto healthy = failed == target ? victim : target;
        ChunkInfo info;
        Check(store.GetInfo(failed, info));
        const bool write_not_submitted = operation == "append" && site == "spdk.handle_open";
        assert(info.Status() ==
                   (write_not_submitted ? KYTESTORE_CHUNK_WRITABLE : KYTESTORE_CHUNK_BROKEN_NOT_AVAILABLE) &&
               info.length == full_page.size());
        if (write_not_submitted) {
          Check(store.Read(failed, 0, full_page.size(), output));
          assert(output == full_page);
        } else
          assert(store.Read(failed, 0, 1, output).code == Code::kChunkBroken);
        Check(store.GetInfo(healthy, info));
        assert(info.Status() == KYTESTORE_CHUNK_WRITABLE);
        Check(store.Read(healthy, 0, full_page.size(), output));
        assert(output == full_page);
        Check(store.Append(healthy, kytestore::tests::ObservedUid(store, healthy), full_page.size(), "x"));
      }
    }
    HandleConcurrency::Run(fs);
    // A submitted read can complete late. Neither a partial result nor a second batch may escape.
    const auto batch = fs.BatchPages();
    const std::string range((batch + 1) * kPayloadBytes, 'd');
    Check(store.Create(701));
    Check(store.Append(701, kytestore::tests::ObservedUid(store, 701), 0, range));
    for (const auto length : {batch * kPayloadBytes, range.size()}) {
      kytestore::fault::Configure(701, {{"spdk.resume", 1000000, 0, 1, Code::kIoTimeout, 80000}});
      const auto before = fs.stats().submissions;
      ChunkBuffer output;
      IoTrace trace(nullptr, false);
      assert(store.Read(701, 0, length, output, &trace, IoDeadline(30000)).code == Code::kDeadlineExceeded);
      assert(kytestore::fault::Snapshot().front().hits == 1 && !output.page_count);
      assert(fs.stats().submissions == before + 1 && !fs.GetIoResources().request_dma_bytes);
      kytestore::fault::Reset();
    }
    Check(store.Create(700));
    kytestore::fault::Configure(700, {{"spdk.write", 1000000, 0, 1, Code::kIoTimeout}});
    const auto first_write = store.Append(700, kytestore::tests::ObservedUid(store, 700), 0, full_page);
    assert(first_write.code == Code::kIoTimeout && first_write.data_io_not_started);
    kytestore::fault::Reset();
    ChunkInfo info;
    Check(store.GetInfo(700, info));
    assert(info.Status() == KYTESTORE_CHUNK_WRITABLE && info.length == 0 && !info.recovery_flags);
    Check(store.Append(700, kytestore::tests::ObservedUid(store, 700), 0, full_page));
    kytestore::fault::Configure(300, {{"spdk.read", 1000000, 0, 1, Code::kIoTimeout}});
    RecoveryStats recovery;
    Check(fs.Recover(kv, recovery));
    assert(recovery.io_retries == 1 && recovery.deferred_chunks == 0 && recovery.damaged_files == 0);
    kytestore::fault::Reset();
    kytestore::fault::Configure(403, {{"spdk.handle_close", 1000000, 0, 1, Code::kIoTimeout}});
    assert(fs.Close().code == Code::kIoTimeout);
    kytestore::fault::Reset();
    Check(fs.Close());
  }
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::spdk_fault
