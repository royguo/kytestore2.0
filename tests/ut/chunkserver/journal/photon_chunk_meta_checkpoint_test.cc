#include "chunkserver/photon_chunk_meta_checkpoint.h"

#include <fcntl.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cassert>
#include <iostream>
#include <thread>

#include "protocol/metadata_format.h"
#include "service/maintenance_scheduler.h"
namespace kytestore::tests::photon_chunk_meta_checkpoint {

using namespace kyte::v2::local;
void Check(const Result& status) {
  if (!status.ok()) {
    std::cerr << status.message << '\n';
    std::abort();
  }
}
struct Progress {
  MemoryLocalKV* kv;      // Metadata catalog exercised during the scan.
  bool stop = false;      // Signals that the progress loop should finish.
  std::size_t ticks = 0;  // Scheduling turns observed while work is active.
  static void* Run(void* arg) {
    auto& self = *static_cast<Progress*>(arg);
    while (!self.stop) {
      ChunkState state{++self.ticks, ChunkStatus::Writable};
      state.options = {1ULL << 20, false};
      state.unique_id = 43;
      Check(self.kv->Put(42, state));
      photon::thread_usleep(100);
    }
    return nullptr;
  }
};
void WriteMarker(const std::string& path) {
  const int fd = ::open(path.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
  assert(fd >= 0);
  assert(::write(fd, "keep", 4) == 4);
  assert(::close(fd) == 0);
}
void CheckMarker(const std::string& path) {
  const int fd = ::open(path.c_str(), O_RDONLY);
  assert(fd >= 0);
  char data[4];
  assert(::read(fd, data, 4) == 4);
  assert(std::string(data, 4) == "keep");
  ::close(fd);
}
void WrongOwner(PhotonChunkMetaCheckpoint* chunk_meta_checkpoint, MemoryLocalKV* kv) {
  assert(chunk_meta_checkpoint->Dump(*kv, 99).code == Code::kInvalidArgument);
}
class ChunkMetaCheckpointTest {
 public:
  static Result Latest(const std::string& directory, const std::string& disk, MemoryLocalKV& kv,
                       ChunkMetaCheckpointInfo& info) {
    ChunkMetaCheckpointInfo checked;
    auto result = PhotonChunkMetaCheckpoint::InspectLatest(directory, disk, checked);
    if (!result.ok()) return result;
    return PhotonChunkMetaCheckpoint::Load(directory + "/chunk_meta_checkpoint." + std::to_string(checked.generation),
                                           disk, kv, info);
  }
};
void Test(const std::string& directory) {
  uint64_t parsed = 0;
  assert(ChunkMetaCheckpointFormat::ParseFileName(ChunkMetaCheckpointFormat::FileName(UINT64_MAX), parsed) &&
         parsed == UINT64_MAX);
  for (const auto name :
       {"checkpoint.7", "other_checkpoint.7", "chunk_meta_checkpoint.01", "chunk_meta_checkpoint.7.tmp"})
    assert(!ChunkMetaCheckpointFormat::ParseFileName(name, parsed));
  MemoryLocalKV kv;
  // Cross two 64 KiB direct writes, then recover the short final batch.
  constexpr size_t records_in_snapshot = 2049;
  for (std::uint64_t i = 0; i < records_in_snapshot; ++i) {
    ChunkState state{i * 7, static_cast<ChunkStatus>(i % 4), i * 10, i + 1};
    state.options = {10000 + i, bool(i % 2)};
    state.unique_id = i + 1;
    Check(kv.Put(i, state));
  }
  const std::string disk_id(32, 'a');
  PhotonChunkMetaCheckpoint chunk_meta_checkpoint(directory, disk_id);
  assert(chunk_meta_checkpoint.Dump(kv, 1, 0).code == Code::kInvalidArgument);
  Progress progress{&kv};
  auto* fiber = photon::thread_create(&Progress::Run, &progress);
  auto* join = photon::thread_enable_join(fiber);
  Check(chunk_meta_checkpoint.Dump(kv, 1, 16));
  const std::string other_snapshot = directory + "/other_checkpoint.1";
  assert(::link((directory + "/chunk_meta_checkpoint.1").c_str(), other_snapshot.c_str()) == 0);
  progress.stop = true;
  photon::thread_join(join);
  assert(progress.ticks > 0);  // foreground fiber made progress while writer ran
  MemoryLocalKV loaded;
  ChunkMetaCheckpointInfo info;
  std::vector<KVRecord> records;
  Check(ChunkMetaCheckpointTest::Latest(directory, disk_id, loaded, info));
  assert(info.generation == 1 && loaded.Metadata().records == records_in_snapshot);
  size_t cursor = 0;
  Check(loaded.CopyBatch(cursor, loaded.SnapshotLimit(), records_in_snapshot, records));
  assert(records.size() == records_in_snapshot);
  for (const auto& record : records) {
    if (record.id == 42) continue;
    assert(record.state.length == record.id * 7);
    assert(record.state.options.capacity == 10000 + record.id &&
           record.state.options.preallocate == bool(record.id % 2));
    assert(record.state.status == static_cast<ChunkStatus>(record.id % 4));
    assert(record.state.unique_id == record.id + 1);
    assert(record.state.seal_time == record.id * 10 && record.state.chunk_journal_sn == record.id + 1);
    assert(record.version != 0);
  }
  // A non-regular hint must fail promptly, not block open() on a FIFO.
  const std::string fifo = directory + "/chunk_meta_checkpoint.fifo";
  assert(::mkfifo(fifo.c_str(), 0600) == 0);
  assert(!PhotonChunkMetaCheckpoint::Load(fifo, disk_id, loaded, info).ok());
  assert(::unlink(fifo.c_str()) == 0);
  const auto old_size = loaded.Metadata().records;
  assert(!PhotonChunkMetaCheckpoint::Load(directory + "/chunk_meta_checkpoint.1", std::string(32, 'b'), loaded, info)
              .ok());
  assert(loaded.Metadata().records == old_size && info.generation == 1);
  assert(PhotonChunkMetaCheckpoint::Inspect(directory + "/chunk_meta_checkpoint.1", disk_id, info, 10).code ==
         Code::kMetadataLimitExceeded);
  assert(PhotonChunkMetaCheckpoint::InspectLatest(directory, disk_id, info, 10).code == Code::kMetadataLimitExceeded);
  // Existing generation must not cause cleanup of someone else's temporary.
  WriteMarker(directory + "/chunk_meta_checkpoint.1.tmp");
  assert(chunk_meta_checkpoint.Dump(kv, 1).code == Code::kAlreadyExists);
  CheckMarker(directory + "/chunk_meta_checkpoint.1.tmp");
  WriteMarker(directory + "/chunk_meta_checkpoint.2.tmp");
  assert(!chunk_meta_checkpoint.Dump(kv, 2).ok());
  CheckMarker(directory + "/chunk_meta_checkpoint.2.tmp");
  assert(::unlink((directory + "/chunk_meta_checkpoint.2.tmp").c_str()) == 0);
  Check(chunk_meta_checkpoint.Dump(kv, 2));
  // Corrupt the newest generation. Loader must fall back to generation 1.
  int fd = ::open((directory + "/chunk_meta_checkpoint.2").c_str(), O_RDWR);
  assert(fd >= 0);
  char bad = '\x7f';
  assert(::pwrite(fd, &bad, 1, 70) == 1);
  ::close(fd);
  Check(ChunkMetaCheckpointTest::Latest(directory, disk_id, loaded, info));
  assert(info.generation == 1);
  MaintenanceScheduler scheduler;
  uint64_t generation = 3;
  MaintenanceScheduler::Job job{MaintenanceTask::ChunkMetaCheckpoint, 1000, [&](const std::atomic<bool>&) {
                                  return chunk_meta_checkpoint.Dump(kv, generation++, 256);
                                }};
  assert(scheduler.Start({}).code == Code::kInvalidArgument);
  assert(scheduler.Start({job, job}).code == Code::kInvalidArgument);
  Check(scheduler.Start({job}));
  assert(scheduler.Start({job}).code == Code::kConflict);
  const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (!scheduler.Stats().tasks[size_t(MaintenanceTask::ChunkMetaCheckpoint)].completed) {
    assert(std::chrono::steady_clock::now() < until);
    photon::thread_usleep(1000);
  }
  scheduler.Stop();
  Check(scheduler.LastResult(MaintenanceTask::ChunkMetaCheckpoint));
  Check(ChunkMetaCheckpointTest::Latest(directory, disk_id, loaded, info));
  assert(info.generation >= 3);
  std::thread foreign(&WrongOwner, &chunk_meta_checkpoint, &kv);
  foreign.join();
  MemoryLocalKV empty;
  Check(chunk_meta_checkpoint.Dump(empty, 100));
  Check(PhotonChunkMetaCheckpoint::Load(directory + "/chunk_meta_checkpoint.100", disk_id, loaded, info));
  assert(info.generation == 100 && loaded.Metadata().records == 0);
  Check(chunk_meta_checkpoint.Dump(empty, 101));
  assert(::access((directory + "/chunk_meta_checkpoint.100").c_str(), F_OK) == 0);
  assert(::access((directory + "/chunk_meta_checkpoint.101").c_str(), F_OK) == 0);
  assert(::access((directory + "/chunk_meta_checkpoint.1").c_str(), F_OK) != 0);
  assert(::access(other_snapshot.c_str(), F_OK) == 0);
  // Invalid snapshots and foreign temporary files are not retention targets.
  assert(::access((directory + "/chunk_meta_checkpoint.2").c_str(), F_OK) == 0);
  CheckMarker(directory + "/chunk_meta_checkpoint.1.tmp");
  PhotonChunkMetaCheckpoint invalid(directory + "/missing", disk_id);
  assert(!invalid.Dump(kv, 1).ok());
}
int Entry(int argc, char** argv) {
  assert(argc == 2);
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  Test(argv[1]);
  photon::fini();
  std::cout << "PASS bounded chunk_meta_checkpoint worker, cooperative progress, CRC fallback, periodic shutdown, "
               "ownership\n";
  return 0;
}
}  // namespace kytestore::tests::photon_chunk_meta_checkpoint
