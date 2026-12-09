#include <photon/photon.h>
#include <photon/thread/thread11.h>

#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>

#include "chunkserver/chunk_recovery.h"
#include "chunkserver/file_chunk_fs.h"
#include "chunkserver/photon_chunk_meta_checkpoint.h"
#include "common/fault_injection.h"
#include "protocol/metadata_format.h"
#include "ut/common/chunk_instance.h"
#include "ut/common/file_io_mock.h"

namespace kytestore::tests::journal_rotation {
using namespace kyte::v2::local;
namespace fs = std::filesystem;
void Check(const Result& r) {
  if (!r.ok()) {
    std::cerr << int(r.code) << ": " << r.message << '\n';
    std::abort();
  }
}
void Verify(LocalChunkStore& store, unsigned count) {
  for (unsigned id = 1; id <= count; ++id) {
    ChunkInfo info;
    Check(store.GetInfo(id, info));
    const auto expected = id % 3 == 0   ? ChunkStatus::LogicalDeleted
                          : id % 2 == 0 ? ChunkStatus::Sealed
                                        : ChunkStatus::Writable;
    assert(info.Status() == uint32_t(expected));
    if (expected == ChunkStatus::LogicalDeleted) {
      std::string data;
      assert(store.Read(id, 0, 1, data).code == Code::kChunkDeleted);
    } else {
      std::string data;
      Check(store.Read(id, 0, 7, data));
      assert(data == "payload");
    }
  }
}
void Rotate(const std::string& path) {
  fs::create_directory(path);
  JournalAnchor saved;
  uint64_t previous_cutoff = 0;
  {
    PhotonFileChunkFS disk(path);
    Check(disk.Ready());
    PhotonChunkJournal journal(path, disk.disk_id(), {4});
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path, disk.disk_id());
    chunk_meta_checkpoint.BindJournal(journal, kv);
    MemoryLocalKV other_directory;
    assert(chunk_meta_checkpoint.Dump(other_directory, 1).code == Code::kInvalidArgument);
    for (unsigned id = 1; id <= 24; ++id) {
      Check(store.Create(id));
      Check(store.Append(id, kytestore::tests::ObservedUid(store, id), 0, "payload"));
      if (id % 2 == 0) Check(store.Seal(id, kytestore::tests::ObservedUid(store, id), 123));
      if (id % 3 == 0) Check(store.Delete(id, ObservedUid(store, id)));
      if (id == 6 || id == 12) {
        Check(chunk_meta_checkpoint.Dump(kv, id));
        previous_cutoff = journal.Anchor().base_chunk_journal_sn;
      }
      assert(fs::file_size(path + "/chunk_op_journal") <= 5 * 4096);
    }
    Check(chunk_meta_checkpoint.Dump(kv, 100));
    saved = journal.Anchor();
    assert(saved.base_chunk_journal_sn == saved.last_chunk_journal_sn && saved.base_chunk_journal_sn > 24);
    assert(journal.Maintenance().retention_pending);
    const std::atomic<bool> stopping = false;
#ifdef KYTE_ENABLE_FAULT_INJECTION
    kytestore::fault::Configure(71, {{"journal.retention.prune", 1000000, 0, 1, Code::kIoError}});
    assert(journal.PruneObsolete(stopping).code == Code::kIoError);
    assert(journal.Maintenance().retention_pending && journal.Maintenance().retention_failures == 1);
    kytestore::fault::Configure(72, {{"journal.retention.delay", 1000000, 0, 1, Code::kIoError, 500000}});
    bool done = false;
    auto join = photon::thread_enable_join(photon::thread_create11([&] {
      Check(journal.PruneObsolete(stopping));
      done = true;
    }));
    while (!kytestore::fault::Snapshot()[0].hits) photon::thread_usleep(100);
    Check(store.Create(25));
    assert(!done);  // A foreground journal append completes while retention is still on its helper.
    photon::thread_join(join);
    kytestore::fault::Reset();
    saved = journal.Anchor();
#else
    Check(journal.PruneObsolete(stopping));
#endif
    assert(journal.Maintenance().removed_files && journal.Maintenance().removed_bytes &&
           !journal.Maintenance().retention_pending);
    size_t snapshots = 0, archives = 0;
    for (const auto& entry : fs::directory_iterator(path)) {
      const auto name = entry.path().filename().string();
      uint64_t number = 0;
      snapshots += ChunkMetaCheckpointFormat::ParseFileName(name, number);
      if (name.starts_with("chunk_op_journal.")) {
        assert(kytestore::SystemUtil::ParseUnsigned(std::string_view(name).substr(17), number) &&
               number > previous_cutoff);
        ++archives;
      }
    }
    assert(snapshots == 2 && archives >= 2);
    Verify(store, 24);
  }
  auto restart = [&] {
    PhotonFileChunkFS disk(path);
    Check(disk.Ready());
    PhotonChunkJournal journal(path, disk.disk_id(), {4});
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    Check(RecoverChunks(path, disk, journal, kv, stats, generation));
    assert(generation == saved.chunk_meta_checkpoint_generation && !stats.damaged_files);
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    Verify(store, 24);
    assert(journal.Maintenance().retention_pending);
    Check(journal.PruneObsolete(std::atomic<bool>{false}));
    assert(!journal.Maintenance().retention_pending);
    assert(journal.LastChunkJournalSn() == saved.last_chunk_journal_sn);
  };
  restart();
  // A damaged newest snapshot can be bridged by the retained previous log.
  const auto snapshot = path + "/chunk_meta_checkpoint." + std::to_string(saved.chunk_meta_checkpoint_generation);
  std::fstream corrupt(snapshot, std::ios::in | std::ios::out | std::ios::binary);
  assert(corrupt);
  char byte;
  corrupt.seekg(80);
  corrupt.read(&byte, 1);
  byte ^= 1;
  corrupt.seekp(80);
  corrupt.write(&byte, 1);
  corrupt.close();
  restart();
}
#ifdef KYTE_ENABLE_FAULT_INJECTION
void Interrupt(const std::string& path, const char* site) {
  fs::create_directory(path);
  {
    PhotonFileChunkFS disk(path);
    Check(disk.Ready());
    PhotonChunkJournal journal(path, disk.disk_id(), {2});
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path, disk.disk_id());
    chunk_meta_checkpoint.BindJournal(journal, kv);
    Check(store.Create(1));
    Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "payload"));
    Check(chunk_meta_checkpoint.Dump(kv, 1));
    Check(store.Create(2));
    Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, "payload"));
    kytestore::fault::Configure(1, {{site, 1000000, 0, 1, Code::kIoError}});
    if (std::string_view(site).starts_with("journal.rotate")) {
      JournalRecord trigger;
      trigger.id = 77;
      trigger.unique_id = 78;
      assert(journal.Append(trigger).code == Code::kIoError);
    } else
      assert(chunk_meta_checkpoint.Dump(kv, 2).code == Code::kIoError);
    assert(kytestore::fault::Snapshot()[0].hits == 1);
    kytestore::fault::Reset();
  }
  {
    PhotonFileChunkFS disk(path);
    Check(disk.Ready());
    PhotonChunkJournal journal(path, disk.disk_id(), {2});
    Check(journal.Ready());
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    Check(RecoverChunks(path, disk, journal, kv, stats, generation));
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    for (unsigned id : {1, 2}) {
      std::string data;
      Check(store.Read(id, 0, 7, data));
      assert(data == "payload");
    }
    PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path, disk.disk_id());
    chunk_meta_checkpoint.BindJournal(journal, kv);
    for (unsigned id = 3; id <= 8; ++id)
      Check(store.Create(id));  // Auto rotation cannot collide with orphan snapshots.
    Check(chunk_meta_checkpoint.Dump(kv, 3));
  }
}
void ConcurrentPrefix(const std::string& path) {
  fs::create_directory(path);
  const std::string old_data = "old", new_data = "new lifetime";
  uint64_t final_chunk_journal_sn = 0;
  {
    PhotonFileChunkFS disk(path);
    Check(disk.Ready());
    PhotonChunkJournal journal(path, disk.disk_id(), {2});
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    PhotonChunkMetaCheckpoint checkpoint(path, disk.disk_id());
    checkpoint.BindJournal(journal, kv);
    Check(store.Create(7, {8192, false}));
    Check(store.Append(7, kytestore::tests::ObservedUid(store, 7), 0, old_data));
    Check(store.Seal(7, kytestore::tests::ObservedUid(store, 7), 70));
    Check(checkpoint.Dump(kv, 10));
    Check(store.Create(8));
    const auto cutoff = journal.LastChunkJournalSn();
    kytestore::fault::Configure(1, {{"chunk_meta_checkpoint.finish_delay", 1000000, 0, 1, Code::kIoError, 500000}});
    bool published = false;
    auto fiber = photon::thread_enable_join(photon::thread_create11([&] {
      Check(checkpoint.Dump(kv, 20, 1));
      published = true;
    }));
    while (!kytestore::fault::Snapshot()[0].hits) photon::thread_usleep(100);
    assert(checkpoint.Dump(kv, 21).code == Code::kBusy);
    Check(store.Delete(7, ObservedUid(store, 7)));
    Check(store.ReclaimDeleted(7));
    Check(store.Create(7, {32768, false}));
    Check(store.Append(7, kytestore::tests::ObservedUid(store, 7), 0, new_data));
    Check(store.Seal(7, kytestore::tests::ObservedUid(store, 7), 71));
    for (unsigned id = 10; id < 17; ++id) Check(store.Create(id));
    final_chunk_journal_sn = journal.LastChunkJournalSn();
    assert(!published && journal.Anchor().base_chunk_journal_sn == 2);
    photon::thread_join(fiber);
    kytestore::fault::Reset();
    const auto anchor = journal.Anchor();
    assert(anchor.base_chunk_journal_sn == cutoff && final_chunk_journal_sn > cutoff + 4 &&
           journal.Maintenance().overlapping_appends >= 10);
    MemoryLocalKV saved;
    ChunkMetaCheckpointInfo info;
    ChunkState old;
    Check(PhotonChunkMetaCheckpoint::Load(path + "/chunk_meta_checkpoint.20", disk.disk_id(), saved, info, &anchor));
    Check(saved.Get(7, old));
    assert(old.options.capacity == 8192 && old.seal_time == 70 && old.length == old_data.size());
    assert(saved.Get(10, old).code == Code::kNotFound);
    Check(journal.PruneObsolete(std::atomic<bool>{false}));
  }
  const auto bridge = path + "/chunk_op_journal.6";
  fs::rename(bridge, bridge + ".saved");
  {
    PhotonFileChunkFS disk(path);
    PhotonChunkJournal journal(path, disk.disk_id(), {2});
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    assert(RecoverChunks(path, disk, journal, kv, stats, generation).code == Code::kCorruption);
  }
  fs::rename(bridge + ".saved", bridge);
  fs::resize_file(path + "/chunk_meta_checkpoint.20", 12);
  for (unsigned restart = 0; restart < 2; ++restart) {
    PhotonFileChunkFS disk(path);
    PhotonChunkJournal journal(path, disk.disk_id(), {2});
    MemoryLocalKV kv;
    RecoveryStats stats;
    uint64_t generation = 0;
    Check(RecoverChunks(path, disk, journal, kv, stats, generation));
    assert(journal.Anchor().chunk_meta_checkpoint_generation == (restart ? 30 : 10) &&
           journal.LastChunkJournalSn() == final_chunk_journal_sn);
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    ChunkInfo info;
    Check(store.GetInfo(7, info));
    assert(info.capacity == 32768 && info.seal_time == 71);
    std::string data;
    Check(store.Read(7, 0, new_data.size(), data));
    assert(data == new_data);
    if (!restart) {
      PhotonChunkMetaCheckpoint checkpoint(path, disk.disk_id());
      checkpoint.BindJournal(journal, kv);
      Check(checkpoint.Dump(kv, 30));
      Check(journal.PruneObsolete(std::atomic<bool>{false}));
    }
  }
}
void PublicationFailure(const std::string& path) {
  fs::create_directory(path);
  {
    PhotonFileChunkFS disk(path);
    Check(disk.Ready());
    PhotonChunkJournal journal(path, disk.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path, disk.disk_id());
    chunk_meta_checkpoint.BindJournal(journal, kv);
    kytestore::fault::Configure(1, {{"meta.put", 1000000, 0, 1, Code::kOutOfMemory}});
    assert(store.Create(1, {100, true}).code == Code::kJournalUnavailable);
    kytestore::fault::Reset();
    assert(!kv.SnapshotValid());
    assert(chunk_meta_checkpoint.Dump(kv, 1).code == Code::kJournalUnavailable);
    assert(journal.Anchor().base_chunk_journal_sn == 0 && journal.LastChunkJournalSn() == 1);
  }
  PhotonFileChunkFS disk(path);
  Check(disk.Ready());
  PhotonChunkJournal journal(path, disk.disk_id());
  Check(journal.Ready());
  MemoryLocalKV kv;
  RecoveryStats stats;
  uint64_t generation = 0;
  Check(RecoverChunks(path, disk, journal, kv, stats, generation));
  ChunkState state;
  Check(kv.Get(1, state));
  assert(state.status == ChunkStatus::Writable);
  assert(state.options.capacity == 100 && state.options.preallocate);
}
#endif
void UnanchoredSnapshot(const std::string& path) {
  fs::create_directory(path);
  PhotonFileChunkFS fs(path);
  Check(fs.Ready());
  PhotonChunkJournal journal(path, fs.disk_id());
  Check(journal.Ready());
  MemoryLocalKV kv;
  LocalChunkStore store(kv, fs);
  store.SetLifecycle(&journal);
  PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path, fs.disk_id());
  chunk_meta_checkpoint.BindJournal(journal, kv);
  {
    std::ofstream interrupted(path + "/chunk_meta_checkpoint.build.tmp");
    interrupted << "incomplete";
  }
  const std::atomic<bool> running = false;
  for (unsigned generation : {1, 2, 4, 5}) {
    Check(store.Create(generation));
    Check(chunk_meta_checkpoint.Dump(kv, generation));
    Check(journal.PruneObsolete(running));
    if (generation == 2) {
      const auto staging = path + "/staged";
      std::filesystem::create_directory(staging);
      PhotonChunkMetaCheckpoint unpublished(staging, fs.disk_id());
      Check(unpublished.Dump(kv, 3));
      std::filesystem::rename(staging + "/chunk_meta_checkpoint.3", path + "/chunk_meta_checkpoint.3");
    }
  }
  assert(!std::filesystem::exists(path + "/chunk_meta_checkpoint.3"));
  assert(!std::filesystem::exists(path + "/chunk_meta_checkpoint.build.tmp"));
  assert(std::filesystem::exists(path + "/chunk_meta_checkpoint.4") &&
         std::filesystem::exists(path + "/chunk_meta_checkpoint.5"));
}
void HeadIntegrity(const std::string& path) {
  fs::create_directory(path);
  PhotonFileChunkFS disk(path);
  Check(disk.Ready());
  {
    PhotonChunkJournal journal(path, disk.disk_id());
    Check(journal.Ready());
    MemoryLocalKV kv;
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    PhotonChunkMetaCheckpoint checkpoint(path, disk.disk_id());
    checkpoint.BindJournal(journal, kv);
    Check(store.Create(1));
    Check(checkpoint.Dump(kv, 1));
  }
  const auto file = path + "/" + ChunkMetaCheckpointHeadFormat::kName;
  std::fstream head(file, std::ios::in | std::ios::out | std::ios::binary);
  char byte;
  head.seekg(48);
  head.read(&byte, 1);
  assert(head);
  head.seekp(48);
  head.put(byte ^ 1);
  head.close();
  {
    PhotonChunkJournal journal(path, disk.disk_id());
    assert(journal.Ready().code == Code::kCorruption);
  }
  fs::remove(file);  // Complete unpruned history can still recover from genesis.
  PhotonChunkJournal journal(path, disk.disk_id());
  Check(journal.Ready());
  MemoryLocalKV kv;
  uint64_t generation = 0;
  Check(journal.RecoverDirectory(kv, generation));
  ChunkState state;
  Check(kv.Get(1, state));
  assert(state.status == ChunkStatus::Writable && state.chunk_journal_sn == 1);
}
class GatedLifecycle final : public ChunkLifecycle {
 public:
  explicit GatedLifecycle(PhotonChunkJournal& journal) : journal_(journal) {}
  enum class Block { None, Create, Release } block = Block::None;
  photon::semaphore entered, resume;
  Result Persist(uint64_t id, ChunkState& state) override {
    if (block == Block::Create && state.status == ChunkStatus::Writable) Wait();
    return journal_.Persist(id, state);
  }
  Result PhysicalDelete(uint64_t id, uint64_t chunk_journal_sn) override {
    if (block == Block::Release) Wait();
    return journal_.PhysicalDelete(id, chunk_journal_sn);
  }

 private:
  void Wait() {
    entered.signal(1);
    resume.wait(1);
    block = Block::None;
  }
  PhotonChunkJournal& journal_;
};
void RecreateDuringRelease(const std::string& path) {
  fs::create_directory(path);
  PhotonFileChunkFS disk(path);
  Check(disk.Ready());
  PhotonChunkJournal journal(path, disk.disk_id());
  Check(journal.Ready());
  MemoryLocalKV kv;
  GatedLifecycle lifecycle(journal);
  LocalChunkStore store(kv, disk);
  store.SetLifecycle(&lifecycle);
  Check(store.Create(1));
  const auto retired = ObservedUid(store, 1);
  Check(store.Delete(1, retired));
  lifecycle.block = GatedLifecycle::Block::Release;
  auto* release = photon::thread_enable_join(photon::thread_create11([&] { Check(store.ReclaimDeleted(1)); }));
  lifecycle.entered.wait(1);
  assert(store.Create(1).code == Code::kBusy);
  ChunkInfo info;
  Check(store.GetInfo(1, info));
  assert(info.unique_id == retired && info.Status() == uint32_t(ChunkStatus::LogicalDeleted));
  std::string bytes;
  assert(store.Read(1, 0, 1, bytes).code == Code::kChunkDeleted && bytes.empty());
  lifecycle.resume.signal(1);
  photon::thread_join(release);
  assert(store.GetInfo(1, info).code == Code::kNotFound);
  Check(store.Create(1));
  assert(store.Delete(1, retired).code == Code::kConflict);
  Check(store.Delete(1, ObservedUid(store, 1)));
  assert(store.Create(1).code == Code::kBusy);
  Check(store.ReclaimDeleted(1));
  lifecycle.block = GatedLifecycle::Block::Create;
  auto* create = photon::thread_enable_join(photon::thread_create11([&] { Check(store.Create(1)); }));
  lifecycle.entered.wait(1);
  assert(store.ReclaimDeleted(1).code == Code::kBusy);
  lifecycle.resume.signal(1);
  photon::thread_join(create);
#ifdef KYTE_ENABLE_FAULT_INJECTION
  Check(store.Delete(1, ObservedUid(store, 1)));
  kytestore::fault::Configure(74, {{"file.delete", 1000000, 0, 1, Code::kIoError}});
  assert(store.Create(1).code == Code::kBusy && store.ReclaimDeleted(1).code == Code::kIoError);
  kytestore::fault::Reset();
  assert(kv.Metadata().reclaim_pending == 1);
  Check(store.RetryRecovery(1));
  assert(store.GetInfo(1, info).code == Code::kNotFound);
  Check(store.Create(1));
#endif
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "replacement"));
  Check(store.Read(1, 0, 11, bytes));
  assert(bytes == "replacement");
}
void Backlog(const std::string& path) {
  fs::create_directory(path);
  PhotonFileChunkFS disk(path);
  PhotonChunkJournal journal(path, disk.disk_id(), {1});
  Check(journal.Ready());
  MemoryLocalKV kv;
  LocalChunkStore store(kv, disk);
  store.SetLifecycle(&journal);
  PhotonChunkMetaCheckpoint checkpoint(path, disk.disk_id());
  checkpoint.BindJournal(journal, kv);
  for (unsigned id = 1; id <= JournalOptions::kBacklogSegments; ++id) Check(store.Create(id, {4090, false}));
  assert(store.Create(100, {4090, false}).code == Code::kBusy && !fs::exists(path + "/100.chunk"));
  assert(store.Seal(1, kytestore::tests::ObservedUid(store, 1), 123).code == Code::kBusy &&
         store.Delete(1, ObservedUid(store, 1)).code == Code::kBusy);
  Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "still writable"));
  std::string value;
  Check(store.Read(1, 0, 14, value));
  assert(value == "still writable");
  const auto cutoff = journal.LastChunkJournalSn();
  Check(checkpoint.Dump(kv, 10));
  assert(cutoff == journal.Anchor().base_chunk_journal_sn);
  Check(store.Create(100, {4090, false}));
  Check(store.Seal(1, kytestore::tests::ObservedUid(store, 1), 123));
  Check(checkpoint.Dump(kv, 11));
  Check(journal.PruneObsolete(std::atomic<bool>{false}));
}
void ReleasedIds(const std::string& path) {
  fs::create_directory(path);
  const std::atomic<bool> running = false;
  RecoveryWorkStats work;
  uint64_t generation = 0;
  {
    PhotonFileChunkFS disk(path);
    Check(disk.Ready());
    PhotonChunkJournal journal(path, disk.disk_id());
    Check(journal.Ready());
    MetadataBudget capacity({1, 1ULL << 20});
    MemoryLocalKV kv(0, &capacity);
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    PhotonChunkMetaCheckpoint chunk_meta_checkpoint(path, disk.disk_id());
    chunk_meta_checkpoint.BindJournal(journal, kv);
    Check(store.Create(1));
    const auto released_uid = ObservedUid(store, 1);
    Check(store.Delete(1, released_uid));
    Check(chunk_meta_checkpoint.Dump(kv, 1));
    assert(store.Create(2).code == Code::kMetadataLimitExceeded);
    Check(ChunkRecovery::RetryPending(store, kv, std::atomic<bool>{true}, &work));
    assert(!work.reclaim.attempts);
    Check(ChunkRecovery::RetryPending(store, kv, running, &work));
    assert(work.reclaim.successes == 1 && kv.Metadata().records == 0 && !kv.Metadata().reclaim_pending);
    std::string bytes = "old";
    ChunkInfo info;
    assert(store.GetInfo(1, info).code == Code::kNotFound && store.Delete(1, released_uid).code == Code::kNotFound);
    assert(store.Read(1, 0, 1, bytes).code == Code::kNotFound && bytes.empty());
    Check(store.Create(2));
    Check(store.Append(2, kytestore::tests::ObservedUid(store, 2), 0, "new"));
    assert(kv.SnapshotLimit() == 1);
    Check(chunk_meta_checkpoint.Dump(kv, 2));
    generation = journal.Anchor().chunk_meta_checkpoint_generation;
    Check(journal.PruneObsolete(running));
  }
  for (bool fallback : {false, true}) {
    if (fallback) fs::resize_file(path + "/chunk_meta_checkpoint." + std::to_string(generation), 8);
    PhotonFileChunkFS disk(path);
    Check(disk.Ready());
    PhotonChunkJournal journal(path, disk.disk_id());
    Check(journal.Ready());
    MetadataBudget capacity({1, 1ULL << 20});
    MemoryLocalKV kv(0, &capacity);
    uint64_t gen = 0;
    RecoveryStats stats;
    Check(RecoverChunks(path, disk, journal, kv, stats, gen));
    LocalChunkStore store(kv, disk);
    store.SetLifecycle(&journal);
    ChunkInfo info;
    std::string bytes;
    Check(store.Read(2, 0, 3, bytes));
    assert(bytes == "new");
    assert(store.GetInfo(1, info).code == Code::kNotFound && kv.Metadata().records == 1);
    if (fallback) {
      Check(store.Delete(2, ObservedUid(store, 2)));
      Check(ChunkRecovery::RetryPending(store, kv, running, &work));
      Check(store.Create(1));
      Check(store.Append(1, kytestore::tests::ObservedUid(store, 1), 0, "reborn"));
      assert(store.ReclaimDeleted(1).code == Code::kConflict);
      Check(store.Read(1, 0, 6, bytes));
      assert(bytes == "reborn");
    }
  }
}
int Entry(int argc, char** argv) {
  assert(argc == 2);
  assert(photon::init(photon::INIT_EVENT_EPOLL, kytestore::tests::file_io_mock::Engine()) == 0);
  const std::string root = argv[1];
  Rotate(root + "/rotation");
  Backlog(root + "/backlog");
  ReleasedIds(root + "/release");
  RecreateDuringRelease(root + "/incarnations");
  UnanchoredSnapshot(root + "/generation-gap");
  HeadIntegrity(root + "/head-integrity");
#ifdef KYTE_ENABLE_FAULT_INJECTION
  unsigned index = 0;
  for (const char* site :
       {"journal.rotate.before_archive", "journal.rotate.before_publish", "journal.rotate.after_publish",
        "chunk_meta_checkpoint.before_head", "chunk_meta_checkpoint.after_head"})
    Interrupt(root + "/fault-" + std::to_string(index++), site);
  PublicationFailure(root + "/publication");
  ConcurrentPrefix(root + "/prefix");
#endif
  photon::fini();
  std::cout << "PASS bounded journal rotation, previous-generation fallback, interruption and publication protection\n";
  return 0;
}
}  // namespace kytestore::tests::journal_rotation
