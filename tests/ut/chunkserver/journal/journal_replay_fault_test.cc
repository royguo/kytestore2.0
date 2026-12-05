#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cassert>

#include "chunkserver/chunk_journal_reader.h"
#include "chunkserver/local_chunk.h"
#include "protocol/metadata_format.h"

namespace kytestore::tests::journal_replay_fault {
using namespace kyte::v2::local;
using Block = JournalFormat::Block;
static const std::string disk(32, 'a');

static Block Encode(uint64_t sequence, uint64_t id) {
  JournalRecord record;
  record.chunk_journal_sn = sequence;
  record.id = id;
  if (id) record.options.capacity = 1U << 20;
  record.unique_id = id ? 100 + id : 0;
  Block block;
  JournalFormat::Encode(block, disk, record);
  return block;
}
static void Write(int fd, const Block& block, size_t count, off_t offset) {
  assert(::pwrite(fd, block.data(), count, offset) == static_cast<ssize_t>(count));
}
static void ReplayDamagedSuffix() {
  // The file descriptor survives each reader, like a journal image retained across owner restarts.
  IoUtil::Fd image{::memfd_create("journal-replay", MFD_CLOEXEC)};
  assert(image.value >= 0);
  const auto header = Encode(0, 0), first = Encode(1, 7), last = Encode(2, 9);
  Write(image.value, header, header.size(), 0);
  Write(image.value, first, first.size(), kPageBytes);
  for (const size_t tail : {size_t{1}, kPageBytes / 2, kPageBytes - 1}) {
    Write(image.value, last, tail, 2 * kPageBytes);
    const off_t end = 2 * kPageBytes + tail;
    assert(::ftruncate(image.value, end) == 0);
    for (unsigned restart = 0; restart < 2; ++restart) {
      JournalSegment segment{71, 72};
      assert(ChunkJournalReader::Header(image.value, disk, segment).code == Code::kCorruption);
      assert(segment.base_chunk_journal_sn == 71 && segment.last_chunk_journal_sn == 72);
      struct stat st {};
      Block bytes;
      assert(::fstat(image.value, &st) == 0 && st.st_size == end);
      assert(::pread(image.value, bytes.data(), bytes.size(), 2 * kPageBytes) == static_cast<ssize_t>(tail));
      assert(std::equal(bytes.begin(), bytes.begin() + tail, last.begin()));
    }
  }
  Block bad_crc = last;
  bad_crc.back() ^= 1;
  // A correctly checksummed record with the wrong sequence must fail just like a damaged record.
  for (const auto& damaged : {bad_crc, Encode(3, 9)}) {
    Write(image.value, damaged, damaged.size(), 2 * kPageBytes);
    for (unsigned restart = 0; restart < 2; ++restart) {
      ChunkJournalReader reader;
      reader.active.value = ::dup(image.value);
      assert(reader.active.value >= 0 && reader.Header(reader.active.value, disk, reader.segment).ok());
      MemoryLocalKV directory;
      assert(reader.ReplayDirectory(disk, 0, directory).code == Code::kCorruption);
      ChunkState state;
      assert(directory.Get(7, state).ok() && state.chunk_journal_sn == 1 && state.unique_id == 107);
      assert(directory.Get(9, state).code == Code::kNotFound);
      Block after;
      assert(::pread(image.value, after.data(), after.size(), 2 * kPageBytes) == ssize_t(after.size()));
      assert(after == damaged);
    }
  }
  Write(image.value, last, last.size(), 2 * kPageBytes);
  ChunkJournalReader clean;
  clean.active.value = ::dup(image.value);
  assert(clean.active.value >= 0 && clean.Header(clean.active.value, disk, clean.segment).ok());
  MemoryLocalKV restored;
  assert(clean.ReplayDirectory(disk, 0, restored).ok());
  ChunkState state;
  assert(restored.Get(9, state).ok() && state.unique_id == 109 && state.chunk_journal_sn == 2);
}

static void ReplayStopsAtRejectedRecord() {
  ChunkJournalReader reader;
  reader.active.value = ::memfd_create("journal-prefix", MFD_CLOEXEC);
  assert(reader.active.value >= 0);
  Write(reader.active.value, Encode(0, 0), kPageBytes, 0);
  for (unsigned i = 1; i <= 18; ++i) Write(reader.active.value, Encode(i, i), kPageBytes, i * kPageBytes);
  assert(reader.Header(reader.active.value, disk, reader.segment).ok());
  std::vector<uint64_t> applied;
  auto visitor = [&](const JournalRecord& r) -> Result {
    if (r.chunk_journal_sn == 17) return {Code::kOutOfMemory, "directory admission"};
    applied.push_back(r.id);
    return {};
  };
  assert(reader.Visit(disk, 0, 18, visitor).code == Code::kOutOfMemory);
  assert(applied.size() == 16 && applied.front() == 1 && applied.back() == 16);
  auto resume = [&](const JournalRecord& r) -> Result {
    applied.push_back(r.id);
    return {};
  };
  assert(reader.Visit(disk, 18, 19, resume).code == Code::kCorruption);
  assert(reader.Visit(disk, 17, 16, resume).code == Code::kCorruption);
  assert(reader.Visit(disk, 16, 16, resume).ok() && applied.size() == 16);
  assert(reader.Visit(disk, 16, 18, resume).ok() && applied.size() == 18);
  for (size_t i = 0; i < applied.size(); ++i) assert(applied[i] == i + 1);
}
static void ReplacementReplay() {
  const ChunkCreateProfile profile{4 * kPayloadBytes};
  JournalRecord install{8, 17, kPayloadBytes, 23, ChunkStatus::Sealed, profile};
  install.install = true;
  install.unique_id = 120;
  install.control.target = {7, install.length, install.seal_time};
  std::optional<ChunkState> state;
  for (unsigned variant = 0; variant < 4; ++variant) {
    auto bad = install;
    if (variant == 0) bad.replaces_unique_id = 3;
    if (variant == 1) bad.control.target.size++;
    if (variant == 2) bad.unique_id = 0;
    if (variant == 3) bad.options.capacity = 0;
    assert(ChunkJournalReader::Apply(state, bad).code == Code::kCorruption && !state);
  }
  assert(ChunkJournalReader::Apply(state, install).ok() && state->replacement && state->Object(17).generation == 120);
  assert(ChunkJournalReader::Apply(state, install).code == Code::kCorruption && state->chunk_journal_sn == 8);
  auto damage = install;
  damage.install = false;
  damage.chunk_journal_sn++;
  damage.status.health = ReplicaHealth::BrokenReadOnly;
  damage.read_limit = 0;
  assert(ChunkJournalReader::Apply(state, damage).ok() && state->ReadableEnd() == 0);
  auto replacement = install;
  replacement.chunk_journal_sn += 2;
  replacement.replaces_unique_id = install.unique_id;
  replacement.unique_id++;
  replacement.install = false;
  for (unsigned variant = 0; variant < 4; ++variant) {
    auto bad = replacement;
    if (variant == 0) ++bad.control.target.revision;
    if (variant == 1) ++bad.replaces_unique_id;
    if (variant == 2) bad.unique_id = bad.replaces_unique_id;
    if (variant == 3) ++bad.options.capacity;
    assert(ChunkJournalReader::Apply(state, bad).code == Code::kCorruption);
    assert(state->unique_id == 120 && state->chunk_journal_sn == 9 && state->ReadableEnd() == 0);
  }
  assert(ChunkJournalReader::Apply(state, replacement).ok() && state->unique_id == 121 && state->WasSealed());
  assert(state->chunk_journal_sn == 10 && state->ReadableEnd() == kPayloadBytes && state->Object(17).generation == 121);
}
int Entry(int, char**) {
  ReplacementReplay();
  ReplayDamagedSuffix();
  ReplayStopsAtRejectedRecord();
  return 0;
}
}  // namespace kytestore::tests::journal_replay_fault
