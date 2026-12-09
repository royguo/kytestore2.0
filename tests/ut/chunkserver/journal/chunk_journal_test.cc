#include "chunkserver/chunk_journal.h"

#include <fcntl.h>
#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <photon/thread/thread11.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cassert>
#include <cstring>
#include <iostream>
#include <thread>

#include "chunkserver/chunk_journal_reader.h"
#include "protocol/metadata_format.h"
namespace kytestore::tests::chunk_journal {
using namespace kyte::v2::local;
const std::string disk(32, 'a');
static void Check(const Result& r) {
  if (!r.ok()) {
    std::cerr << r.message << '\n';
    std::abort();
  }
}
struct Pulse {
  bool done = false;   // Test workload has finished.
  unsigned ticks = 0;  // Scheduler ticks observed while the workload ran.
  void Run() {
    while (!done) {
      ++ticks;
      photon::thread_usleep(100);
    }
  }
};
struct AppendTask {
  PhotonChunkJournal* journal;         // Journal accepting the concurrent append.
  std::uint64_t id;                    // Logical Chunk to journal.
  std::uint64_t chunk_journal_sn = 0;  // Durable sequence returned by the append.
  void Run() {
    JournalRecord r;
    r.id = id;
    r.unique_id = id + 1;
    Check(journal->Append(r));
    chunk_journal_sn = r.chunk_journal_sn;
  }
};
static void WrongOwner(PhotonChunkJournal* journal) { assert(journal->Ready().code == Code::kInvalidArgument); }
static void Test(const std::string& dir) {
  const std::string path = dir + "/chunk_op_journal";
  // A missing log on a nonempty disk is damage, not a fresh initialization.
  const std::string missing_dir = dir + "/missing-log";
  assert(::mkdir(missing_dir.c_str(), 0700) == 0);
  const std::string orphan = missing_dir + "/42.chunk";
  int fixture = ::open(orphan.c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
  assert(fixture >= 0);
  assert(::write(fixture, "preserve", 8) == 8);
  ::close(fixture);
  {
    PhotonChunkJournal missing(missing_dir, disk);
    assert(missing.Ready().code == Code::kCorruption);
  }
  assert(::access((missing_dir + "/chunk_op_journal").c_str(), F_OK) != 0);
  struct stat orphan_stat {};
  assert(::stat(orphan.c_str(), &orphan_stat) == 0 && orphan_stat.st_size == 8);
  assert(::unlink(orphan.c_str()) == 0 && ::rmdir(missing_dir.c_str()) == 0);
  // Only disk identity and locking infrastructure may precede the first log.
  fixture = ::open((dir + "/disk.conf").c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
  assert(fixture >= 0);
  ::close(fixture);
  fixture = ::open((dir + "/.kyte.lock").c_str(), O_CREAT | O_EXCL | O_WRONLY, 0600);
  assert(fixture >= 0);
  ::close(fixture);
  {
    PhotonChunkJournal j(dir, disk);
    Check(j.Ready());
    assert(j.LastChunkJournalSn() == 0);
    std::thread foreign(WrongOwner, &j);
    foreign.join();
    JournalRecord missing_identity;
    assert(j.Append(missing_identity).code == Code::kInvalidArgument);
    Pulse pulse;
    auto* p = photon::thread_enable_join(photon::thread_create11(&Pulse::Run, &pulse));
    AppendTask tasks[8];
    photon::join_handle* handles[8];
    for (unsigned i = 0; i < 8; ++i) {
      tasks[i] = {&j, i};
      handles[i] = photon::thread_enable_join(photon::thread_create11(&AppendTask::Run, &tasks[i]));
    }
    for (auto* h : handles) photon::thread_join(h);
    pulse.done = true;
    photon::thread_join(p);
    assert(pulse.ticks > 0 && j.LastChunkJournalSn() == 8);
    std::vector<JournalRecord> records;
    Check(j.Replay(0, records));
    assert(records.size() == 8);
    for (unsigned i = 0; i < 8; ++i) assert(records[i].chunk_journal_sn == i + 1);
    JournalRecord sealed;
    sealed.id = 1;
    sealed.unique_id = 2;
    sealed.length = 123;
    sealed.seal_time = 42;
    sealed.status = ChunkStatus::Sealed;
    Check(j.Append(sealed));
    assert(sealed.chunk_journal_sn == 9);
    JournalRecord broken;
    broken.id = 2;
    broken.unique_id = 3;
    broken.status = ChunkStatus::BrokenReadOnly;
    Check(j.Append(broken));
    JournalRecord deleted;
    deleted.id = 3;
    deleted.unique_id = 4;
    deleted.status = ChunkStatus::LogicalDeleted;
    Check(j.Append(deleted));
    assert(j.LastChunkJournalSn() == 11);
    assert(j.Replay(12, records).code == Code::kCorruption);
    Check(j.Replay(8, records));
    assert(records.size() == 3 && records[0].length == 123 && records[0].seal_time == 42);
    // Same-process simultaneous writer is rejected by the per-file lock.
    PhotonChunkJournal second(dir, disk);
    assert(!second.Ready().ok());
  }
  struct stat before {};
  assert(::stat(path.c_str(), &before) == 0 && before.st_size == 12 * 4096);
  {
    PhotonChunkJournal j(dir, disk);
    Check(j.Ready());
    assert(j.LastChunkJournalSn() == 11);
    std::vector<JournalRecord> records;
    Check(j.Replay(0, records));
    assert(records.size() == 11);
    Check(j.Replay(11, records));
    assert(records.empty());
  }
  // A short suffix is ambiguous; preserve it and fail closed.
  int fd = ::open(path.c_str(), O_WRONLY | O_APPEND);
  assert(fd >= 0);
  char suffix[17]{};
  assert(::write(fd, suffix, sizeof(suffix)) == sizeof(suffix));
  assert(::close(fd) == 0);
  {
    PhotonChunkJournal j(dir, disk);
    assert(j.Ready().code == Code::kCorruption);
    JournalRecord rejected;
    rejected.id = 999;
    assert(j.Append(rejected).code == Code::kCorruption);
  }
  {
    PhotonChunkJournal restarted(dir, disk);
    assert(restarted.Ready().code == Code::kCorruption);
    JournalRecord rejected;
    rejected.id = 1000;
    assert(restarted.Append(rejected).code == Code::kCorruption);
  }
  struct stat after {};
  assert(::stat(path.c_str(), &after) == 0 && after.st_size == before.st_size + 17);
  // Test fixture repair only; production never silently truncates.
  fd = ::open(path.c_str(), O_WRONLY);
  assert(fd >= 0);
  assert(::ftruncate(fd, before.st_size) == 0);
  ::close(fd);
  {
    PhotonChunkJournal j(dir, std::string(32, 'b'));
    assert(j.Ready().code == Code::kCorruption);
  }
  // A fully present corrupt last record is NOT silently truncated or replayed.
  fd = ::open(path.c_str(), O_RDWR);
  assert(fd >= 0);
  char value;
  assert(::pread(fd, &value, 1, 11 * 4096 + 100) == 1);
  value ^= 1;
  assert(::pwrite(fd, &value, 1, 11 * 4096 + 100) == 1);
  ::close(fd);
  {
    PhotonChunkJournal j(dir, disk);
    assert(j.Ready().code == Code::kCorruption);
    JournalRecord rejected;
    rejected.id = 999;
    assert(j.Append(rejected).code == Code::kCorruption);
  }
  {
    PhotonChunkJournal restarted(dir, disk);
    assert(restarted.Ready().code == Code::kCorruption);
    JournalRecord rejected;
    rejected.id = 1000;
    assert(restarted.Append(rejected).code == Code::kCorruption);
  }
  assert(::stat(path.c_str(), &after) == 0 && after.st_size == before.st_size);
}

void DispositionEncoding() {
  ChunkState state{8192, ChunkStatus::Sealed, 0, 7};
  // An empty EC unit can outlive its Group and a CS restart. Both recovery paths must
  // return the original profile so inventory can associate the tag with the correct Group.
  state.options.replica_type = kytestore::ReplicaType::EcUaw;
  state.options.ec_shard_index = 5;
  state.options.preallocate = true;
  state.options.creation_tag = 0xfedcba9876543210ULL;
  state.options.capacity = 16384;
  state.unique_id = 28;
  state.SetStatus(ChunkStatus::BrokenReadOnly);
  state.LimitReads(kPayloadBytes);
  ChunkMetaCheckpointFormat::Record checkpoint;
  ChunkMetaCheckpointFormat::EncodeRecord(checkpoint.data(), 42, state.JournaledState());
  KVRecord decoded;
  assert(ChunkMetaCheckpointFormat::DecodeRecord(checkpoint, decoded));
  assert(decoded.state.options == state.options);
  assert(decoded.state.WasSealed() && decoded.state.length == 8192 && decoded.state.ReadableEnd() == kPayloadBytes);
  JournalRecord record{8, 42, state.length, 0, state.status, state.options};
  record.unique_id = state.unique_id;
  record.read_limit = state.read_limit;
  JournalFormat::Block block;
  JournalFormat::Encode(block, disk, record);
  JournalRecord replay;
  assert(JournalFormat::Decode(block.data(), disk, 8, replay) && replay.status == state.status &&
         replay.options == state.options && replay.read_limit == state.read_limit);
  auto prior = std::optional{state};
  replay.read_limit = UINT64_MAX;
  assert(ChunkJournalReader::Apply(prior, replay).code == Code::kCorruption);
  replay.read_limit = state.read_limit;
  replay.status.phase = ChunkPhase::Unsealed;
  assert(ChunkJournalReader::Apply(prior, replay).code == Code::kCorruption);
  record.status.phase = ChunkPhase::LogicalDeleted;  // Inconsistent axes, even with a correctly recomputed CRC.
  JournalFormat::Encode(block, disk, record);
  assert(!JournalFormat::Decode(block.data(), disk, 8, replay));
  JournalRecord install{8, 42, 8192, 0, ChunkStatus::Sealed, state.options};
  install.unique_id = 73;
  install.install = true;
  prior.reset();
  assert(ChunkJournalReader::Apply(prior, install).code == Code::kCorruption);
  install.control.target = {3, install.length, install.seal_time};
  prior = state;
  assert(ChunkJournalReader::Apply(prior, install).code == Code::kCorruption);
  auto replacement = install;
  replacement.install = false;
  replacement.replaces_unique_id = state.unique_id;
  prior->status.phase = ChunkPhase::Unsealed;
  assert(ChunkJournalReader::Apply(prior, replacement).code == Code::kCorruption);
  prior->target = {2, install.length, install.seal_time};
  assert(ChunkJournalReader::Apply(prior, replacement).code == Code::kCorruption);
  prior->target = install.control.target;
  Check(ChunkJournalReader::Apply(prior, replacement));
  prior.reset();
  Check(ChunkJournalReader::Apply(prior, install));
  assert(prior->replacement && prior->unique_id == install.unique_id && prior->WasSealed());
  JournalRecord logical{9, 42, 8192, 0, ChunkStatus::LogicalDeleted, state.options};
  logical.unique_id = install.unique_id;
  Check(ChunkJournalReader::Apply(prior, logical));
  JournalRecord physical;
  physical.id = 42;
  physical.status = ChunkStatus::LogicalDeleted;
  physical.chunk_journal_sn = 10;
  physical.logical_delete_sn = 8;
  assert(ChunkJournalReader::Apply(prior, physical).code == Code::kCorruption && prior->NeedsReclaim());
  physical.logical_delete_sn = 9;
  Check(ChunkJournalReader::Apply(prior, physical));
  assert(!prior);
  assert(ChunkJournalReader::Apply(prior, physical).code == Code::kCorruption);
}
void FreezeTransitions() {
  const ChunkFreezeToken token{UINT64_MAX, 7};
  ChunkState state{0, ChunkStatus::Writable, 0, 2};
  state.options.capacity = 1 << 20;
  state.unique_id = 42;
  std::optional<ChunkState> prior = state;
  JournalRecord freeze{3, 1, 77, 0, ChunkStatus::Frozen, state.options};
  freeze.unique_id = 42;
  freeze.control.freeze = token;
  Check(ChunkJournalReader::Apply(prior, freeze));
  assert(prior->status == ChunkStatus::Frozen && prior->freeze == token && !prior->ReadyForRepair());
  auto invalid = freeze;
  invalid.chunk_journal_sn++;
  invalid.status = ChunkStatus::Writable;
  invalid.control = {};
  assert(ChunkJournalReader::Apply(prior, invalid).code == Code::kCorruption);
  invalid = freeze;
  invalid.control.freeze.freeze_operation_id++;
  assert(ChunkJournalReader::Apply(prior, invalid).code == Code::kCorruption);
  invalid = freeze;
  ++invalid.length;
  assert(ChunkJournalReader::Apply(prior, invalid).code == Code::kCorruption);
  auto damaged = freeze;
  damaged.status = ChunkStatus::BrokenReadOnly;
  damaged.read_limit = 70;
  damaged.control.RecordDamage(PageChecksum, 5);
  Check(ChunkJournalReader::Apply(prior, damaged));
  assert(!prior->ReadyForRepair() && prior->ReadableEnd() == 70);
  // Verify all eight range slots, including high page-index bits, next to the
  // writer epoch and freeze operation ID in the fixed-size checkpoint and journal.
  for (unsigned i = 1; i < DamageInfo::kMaxRanges; ++i) prior->RecordDamage(PageChecksum, (uint64_t{1} << 48) + i * 2);
  ChunkMetaCheckpointFormat::Record bytes{};
  ChunkMetaCheckpointFormat::EncodeRecord(bytes.data(), 1, *prior);
  KVRecord checkpoint;
  assert(ChunkMetaCheckpointFormat::DecodeRecord(bytes, checkpoint));
  assert(static_cast<ReplicaControl&>(checkpoint.state) == static_cast<ReplicaControl&>(*prior));
  JournalFormat::Block page;
  damaged.control = *prior;
  JournalFormat::Encode(page, disk, damaged);
  JournalRecord decoded;
  assert(JournalFormat::Decode(page.data(), disk, damaged.chunk_journal_sn, decoded) &&
         decoded.control == damaged.control);
  invalid = damaged;
  invalid.status.phase = ChunkPhase::Unsealed;
  invalid.control.freeze = {};
  assert(ChunkJournalReader::Apply(prior, invalid).code == Code::kCorruption);
  invalid = damaged;
  invalid.control.freeze.writer_epoch = 0;
  JournalFormat::Encode(page, disk, invalid);
  assert(!JournalFormat::Decode(page.data(), disk, invalid.chunk_journal_sn, decoded));

  // A missing footer keeps a short replica Frozen and broken. Delete can follow only the durable final
  // decision, including when recovery starts at a checkpoint between the Freeze and logical deletion.
  JournalRecord remove{6, freeze.id, damaged.length, 0, ChunkStatus::LogicalDeleted, state.options};
  remove.unique_id = state.unique_id;
  assert(ChunkJournalReader::Apply(prior, remove).code == Code::kCorruption);
  damaged.chunk_journal_sn = 5;
  damaged.control.target = {11, damaged.length + 1, 99};
  Check(ChunkJournalReader::Apply(prior, damaged));
  auto other = remove;
  ++other.unique_id;
  assert(ChunkJournalReader::Apply(prior, other).code == Code::kCorruption);
  Check(ChunkJournalReader::Apply(prior, remove));
  auto physical = remove;
  physical.logical_delete_sn = remove.chunk_journal_sn;
  ++physical.chunk_journal_sn;
  Check(ChunkJournalReader::Apply(prior, physical));
  assert(!prior);
}

static void BatchedPrefix(const std::string& directory) {
  const auto path = directory + "/long-prefix";
  IoUtil::Fd fd{open(path.c_str(), O_CREAT | O_EXCL | O_RDWR | O_DIRECT, 0600)};
  assert(fd.value >= 0);
  constexpr uint64_t base = 23, records = 520;
  alignas(kPageBytes) JournalFormat::Block page;
  JournalRecord record;
  for (uint64_t i = 0; i <= records; ++i) {
    record.chunk_journal_sn = base + i;
    record.id = i;
    record.unique_id = i;
    JournalFormat::Encode(page, disk, record);
    assert(pwrite(fd.value, page.data(), page.size(), off_t(i * kPageBytes)) == ssize_t(page.size()));
  }
  ChunkJournalReader reader;
  reader.active.value = dup(fd.value);
  Check(ChunkJournalReader::Header(reader.active.value, disk, reader.segment));
  const uint64_t first = base + 3, last = base + records - 2;
  uint64_t seen = first;
  auto visit = [&](const JournalRecord& row) {
    assert(row.chunk_journal_sn == ++seen && row.id == seen - base);
    return Result{};
  };
  Check(reader.Visit(disk, first, last, visit));
  assert(seen == last);
  constexpr uint64_t bad = 310;
  assert(pread(fd.value, page.data(), page.size(), bad * kPageBytes) == ssize_t(page.size()));
  page[200] ^= 1;
  assert(pwrite(fd.value, page.data(), page.size(), bad * kPageBytes) == ssize_t(page.size()));
  seen = first;
  assert(reader.Visit(disk, first, last, visit).code == Code::kCorruption && seen == base + bad - 1);
}

int Entry(int argc, char** argv) {
  assert(argc == 2);
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_NONE) == 0);
  Test(argv[1]);
  BatchedPrefix(argv[1]);
  DispositionEncoding();
  FreezeTransitions();
  photon::fini();
  std::cout << "PASS lifecycle journal durable replay, CRC, suffix, owner, cooperative progress\n";
  return 0;
}
}  // namespace kytestore::tests::chunk_journal
