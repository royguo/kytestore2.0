#include <photon/photon.h>

#include <cassert>

#include "chunkserver/chunk_recovery.h"
#include "chunkserver/chunk_scrubber.h"
#include "chunkserver/file_chunk_fs.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"

namespace kytestore::tests::chunk_scrub {
using namespace kyte::v2::local;
int Entry(int argc, char** argv) {
  assert(argc == 2 && photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  {
    RepairBandwidth budget;
    budget.Configure(1);
    assert(budget.TryAcquire(RepairTraffic::Write, budget.kQuantum));
    budget.Configure(1);
    assert(!budget.TryAcquire(RepairTraffic::Serve, budget.kQuantum));
    assert(budget.Acquire(RepairTraffic::Verify, budget.kQuantum, IoDeadline(0)).code == Code::kDeadlineExceeded);
    assert(budget.Stats().bytes[size_t(RepairTraffic::Write)] == budget.kQuantum);
    budget.Stop();
    assert(budget.Acquire(RepairTraffic::Receive, 1, {}).code == Code::kUnavailable);
  }
  {
    PhotonFileChunkFS fs(argv[1]);
    assert(fs.Ready().ok());
    PhotonChunkJournal journal(argv[1], fs.disk_id());
    assert(journal.Ready().ok());
    MemoryLocalKV kv;
    RecoveryStats recovered;
    uint64_t generation = 0;
    assert(RecoverChunks(argv[1], fs, journal, kv, recovered, generation).ok());
    LocalChunkStore store(kv, fs);
    store.SetLifecycle(&journal);
    ChunkRepairOptions options;
    options.scrub_pages = 1;
    store.ConfigureRepair(options);
    ChunkScrubber scrub(store, kv, nullptr);
    const std::string data(4 * kPayloadBytes + 5, 's');
    for (uint64_t id : {11, 12, 13, 14, 15}) {
      assert(store.Create(id).ok() && store.Append(id, kytestore::tests::ObservedUid(store, id), 0, data).ok());
      if (id != 15) assert(store.Seal(id, kytestore::tests::ObservedUid(store, id), 19).ok());
    }
    assert(store.Trim(11, ObservedUid(store, 11), kPayloadBytes, kPayloadBytes).ok());
    Page page;
    assert(fs.ReadPage(12, 2, page).ok());
    page[kHeaderBytes] ^= std::byte{1};
    assert(fs.WritePage(12, 2, page).ok());
    ChunkState seq;
    assert(store.Stat(13, seq).ok() && fs.ReadPage(13, 2, page).ok());
    ChunkFormat::EncodePage(13, seq.unique_id, 2, kPayloadBytes, 1, page);
    assert(fs.WritePage(13, 2, page).ok());
    assert(fs.Delete(14).ok());  // directory still has the selected instance
    assert(fs.ReadPage(15, 4, page).ok());
    page[kHeaderBytes] ^= std::byte{1};
    assert(fs.WritePage(15, 4, page).ok());
    options.scrub_interval_us = 0;
    store.ConfigureRepair(options);
    assert(scrub.Tick().ok() && !scrub.Stats().pages && !scrub.Stats().inspected);
    options.scrub_interval_us = ChunkRepairOptions{}.scrub_interval_us;
    store.ConfigureRepair(options);
    for (unsigned i = 0; i < 140 && scrub.Stats().passes < 2; ++i) scrub.Tick();
    assert(scrub.Stats().passes >= 2 && scrub.Stats().defects == 4 && scrub.Stats().discarded >= 1);
    ChunkState state;
    assert(store.ReplicaInfo(11, state).ok() && state.status == ChunkStatus::Sealed);
    assert(store.ReplicaInfo(12, state).ok() && state.status == ChunkStatus::BrokenReadOnly);
    assert(store.ReplicaInfo(13, state).ok() && state.ReadableEnd() == 2 * kPayloadBytes);
    assert(store.ReplicaInfo(14, state).ok() && state.status == ChunkStatus::BrokenNotAvailable);
    assert(store.ReplicaInfo(15, state).ok() && state.status == ChunkStatus::BrokenReadOnly);
  }
  photon::fini();
  return 0;
}
}  // namespace kytestore::tests::chunk_scrub
