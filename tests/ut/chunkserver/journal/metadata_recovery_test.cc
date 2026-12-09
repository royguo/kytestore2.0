#include <photon/photon.h>

#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>

#include "chunkserver/chunk_recovery.h"
#include "chunkserver/file_chunk_fs.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "client/chunkserver_client.h"
#include "common/memory_budget.h"
#include "protocol/metadata_format.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"

namespace kytestore::tests::metadata_recovery {
using namespace kyte::v2::local;
class MetadataRecoveryTest {
 public:
  static void Check(const Result& r) {
    if (!r.ok()) {
      std::cerr << CodeName(r.code) << ": " << r.message << '\n';
      std::abort();
    }
  }
  static void Run(const std::string& path) {
    {
      MetadataBudget budget({2, 1ULL << 20});
      MemoryLocalKV kv(0, &budget);
      PhotonFileChunkFS fs(path);
      Check(fs.Ready());
      PhotonChunkJournal journal(path, fs.disk_id());
      Check(journal.Ready());
      LocalChunkStore store(kv, fs);
      store.SetLifecycle(&journal);
      PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path, fs.disk_id());
      chunk_meta_checkpoint.BindJournal(journal, kv);
      Check(store.Create(1));
      Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "one"));
      Check(chunk_meta_checkpoint.Dump(kv, 1));
      Check(store.Create(2));
      Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, "two"));
      Check(chunk_meta_checkpoint.Dump(kv, 2));
      assert(store.Create(3).code == Code::kMetadataLimitExceeded);
      assert(!std::filesystem::exists(path + "/3.chunk") && journal.LastChunkJournalSn() == 2);
      PhotonChunkServer server(store);
      Check(server.Start(0));
      kytestore::client::ChunkServerClient client;
      Check(client.Connect("127.0.0.1", server.port()));
      assert(client.Create(3).code == Code::kMetadataLimitExceeded);
      std::string data;
      Check(client.Read(1, 0, 3, data));
      assert(data == "one");
      const auto metrics = server.GetMetricsSnapshot();
      assert(metrics.errors[size_t(Code::kMetadataLimitExceeded)] == 1);
      assert(metrics.resources.metadata.records == 2 && metrics.resources.metadata.rejected >= 2);
      client.Close();
      server.Stop();
    }
    // The prior chunk_meta_checkpoint has one record. A limit of one must still fail,
    // never treat the newest two-record chunk_meta_checkpoint as corruption and fall back.
    for (auto options : {MetadataOptions{1, 1ULL << 20}, MetadataOptions{2, 1024}}) {
      PhotonFileChunkFS fs(path);
      Check(fs.Ready());
      PhotonChunkJournal journal(path, fs.disk_id());
      Check(journal.Ready());
      MetadataBudget budget(options);
      MemoryLocalKV kv(0, &budget);
      RecoveryStats stats;
      uint64_t generation = 0;
      const auto bytes = budget.Snapshot().bytes;
      assert(RecoverChunks(path, fs, journal, kv, stats, generation).code == Code::kMetadataLimitExceeded);
      assert(kv.Metadata().records == 0 && budget.Snapshot().bytes == bytes && stats.damaged_files == 0 &&
             journal.LastChunkJournalSn() == 2);
    }
    {
      PhotonFileChunkFS fs(path);
      Check(fs.Ready());
      PhotonChunkJournal journal(path, fs.disk_id());
      Check(journal.Ready());
      MetadataBudget budget({2, 1ULL << 20});
      MemoryLocalKV kv(0, &budget);
      RecoveryStats stats;
      uint64_t generation = 0;
      const auto before = kytestore::memory::GetBudgetSnapshot();
      assert(kytestore::memory::SetBudgetLimit(before.used + 256));
      auto result = RecoverChunks(path, fs, journal, kv, stats, generation);
      assert(kytestore::memory::SetBudgetLimit(0));
      assert(result.code == Code::kOutOfMemory && !kv.Metadata().records && journal.LastChunkJournalSn() == 2);
      Check(RecoverChunks(path, fs, journal, kv, stats, generation));
      assert(generation == 2 && kv.Metadata().records == 2);
      LocalChunkStore store(kv, fs);
      store.SetLifecycle(&journal);
      std::string out;
      Check(store.Read(1, 0, 3, out));
      assert(out == "one");
      Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 3, "more"));
      Check(store.Seal(1, kytestore::tests::ObservedUid(store, 1), 123));
      Check(store.Delete(2, ObservedUid(store, 2)));
      assert(store.Create(3).code == Code::kMetadataLimitExceeded);
      PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path, fs.disk_id());
      chunk_meta_checkpoint.BindJournal(journal, kv);
      kv.RecordPhysicalUsage(fs.PhysicalUsedBytes());
      Check(chunk_meta_checkpoint.Dump(kv, 3));  // Maintenance still works at the record limit.
      assert(kv.Metadata().states[1] == 1 && kv.Metadata().states[3] == 1);
      ChunkMetaCheckpointInfo info;
      Check(PhotonChunkMetaCheckpoint::Inspect(path + "/chunk_meta_checkpoint.3", fs.disk_id(), info));
      assert(info.space.logical_used_bytes == 7 &&
             info.space.logical_capacity_bytes == kv.Metadata().logical_capacity_bytes);
      assert(info.space.physical_used_bytes && info.space.physical_used_bytes == kv.Metadata().physical_used_bytes);
      Corruptions(path, fs.disk_id());
    }
    {
      PhotonFileChunkFS fs(path);
      Check(fs.Ready());
      PhotonChunkJournal journal(path, fs.disk_id());
      Check(journal.Ready());
      MetadataBudget budget({2, 1ULL << 20});
      MemoryLocalKV kv(0, &budget);
      RecoveryStats stats;
      uint64_t generation = 0;
      Check(RecoverChunks(path, fs, journal, kv, stats, generation));
      LocalChunkStore store(kv, fs);
      std::string out;
      Check(store.Read(1, 0, 7, out));
      assert(out == "onemore");
      ChunkInfo info;
      Check(store.GetInfo(2, info));
      assert(info.Status() == 3);
    }
    ReplayLimit(path + "/journal-only");
  }
  static void ReplayLimit(const std::string& path) {
    std::filesystem::create_directory(path);
    {
      PhotonFileChunkFS fs(path);
      Check(fs.Ready());
      PhotonChunkJournal journal(path, fs.disk_id());
      Check(journal.Ready());
      MetadataBudget budget({3, 1ULL << 20});
      MemoryLocalKV kv(0, &budget);
      LocalChunkStore store(kv, fs);
      store.SetLifecycle(&journal);
      for (uint64_t id = 1; id <= 3; ++id) Check(store.Create(id));
    }
    for (size_t limit : {2, 3}) {
      PhotonFileChunkFS fs(path);
      Check(fs.Ready());
      PhotonChunkJournal journal(path, fs.disk_id());
      Check(journal.Ready());
      MetadataBudget budget({limit, 1ULL << 20});
      MemoryLocalKV kv(0, &budget);
      RecoveryStats stats;
      uint64_t generation = 0;
      const auto result = RecoverChunks(path, fs, journal, kv, stats, generation);
      assert(result.code == (limit == 2 ? Code::kMetadataLimitExceeded : Code::kOk));
      assert(kv.Metadata().records == limit && !stats.damaged_files && journal.LastChunkJournalSn() == 3 &&
             !generation);
    }
  }
  static void Corruptions(const std::string& path, const std::string& disk) {
    std::ifstream in(path + "/chunk_meta_checkpoint.3", std::ios::binary);
    std::string bytes{std::istreambuf_iterator<char>(in), {}};
    assert(bytes.size() == ChunkMetaCheckpointFormat::kHeaderSize + 3 * ChunkMetaCheckpointFormat::kRecordSize);
    MetadataBudget budget({10, 1ULL << 20});
    MemoryLocalKV output(0, &budget);
    Check(output.Put(900, {9}));
    const auto used = budget.Snapshot().bytes;
    ChunkMetaCheckpointInfo info{99, 99, 99};
    for (bool duplicate : {false, true}) {
      auto bad = bytes;
      if (duplicate) {
        auto* first = bad.data() + ChunkMetaCheckpointFormat::kHeaderSize;
        std::memcpy(first + ChunkMetaCheckpointFormat::kRecordSize, first, ChunkMetaCheckpointFormat::kRecordSize);
        auto crc = MetadataEncoding::UpdateCrc(~0U, bad.data(), bad.size() - ChunkMetaCheckpointFormat::kRecordSize);
        auto footer = ChunkMetaCheckpointFormat::MakeFooter(2, 3, crc, 4, {});
        std::memcpy(bad.data() + bad.size() - footer.size(), footer.data(), footer.size());
      } else
        bad.back() ^= 1;  // Fails only after the entire candidate was populated.
      const auto file = path + "/bad-chunk_meta_checkpoint";
      {
        std::ofstream out(file, std::ios::binary);
        out.write(bad.data(), bad.size());
      }
      assert(PhotonChunkMetaCheckpoint::Load(file, disk, output, info).code == Code::kCorruption);
      ChunkState state;
      Check(output.Get(900, state));
      assert(state.length == 9);
      assert(output.Metadata().records == 1 && info.generation == 99 && budget.Snapshot().bytes == used);
    }
  }
};
int Entry(int argc, char** argv) {
  assert(argc == 2 && photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  MetadataRecoveryTest::Run(argv[1]);
  photon::fini();
  std::cout << "PASS quota/OOM without fallback, no partial directory publication, CRC/duplicate checks, maintenance "
               "at limit\n";
  return 0;
}
}  // namespace kytestore::tests::metadata_recovery
