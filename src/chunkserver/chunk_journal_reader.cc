#include "chunkserver/chunk_journal_reader.h"

#include <fcntl.h>
#include <sys/stat.h>

#include <memory>
#include <new>

#include "chunkserver/local_chunk.h"
#include "protocol/metadata_format.h"
#include "service/chunkserver_options.h"

namespace kyte::v2::local {
std::string ChunkJournalReader::ArchiveName(uint64_t end) { return "chunk_op_journal." + std::to_string(end); }

Result ChunkJournalReader::ReadCheckpointHead(const std::string& disk, ChunkMetaCheckpointHead& head) const {
  head = {};
  IoUtil::Fd source{::openat(directory_fd, ChunkMetaCheckpointHeadFormat::kName,
                             O_RDONLY | O_DIRECT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
  if (source.value < 0) return errno == ENOENT ? Result{} : IoUtil::Error("open checkpoint head");
  struct stat st {};
  if (::fstat(source.value, &st) < 0) return IoUtil::Error("stat checkpoint head");
  alignas(kPageBytes) ChunkMetaCheckpointHeadFormat::Block block;
  if (!S_ISREG(st.st_mode) || st.st_size != off_t(block.size())) return IoUtil::Corrupt("invalid checkpoint head size");
  auto status = IoUtil::ReadAll(source.value, block.data(), block.size());
  if (!status.ok()) return status;
  if (!ChunkMetaCheckpointHeadFormat::Decode(block, disk, head) || head.current.cutoff > segment.last_chunk_journal_sn)
    return IoUtil::Corrupt("invalid checkpoint head or durable journal tail");
  return {};
}

Result ChunkJournalReader::ReplayDirectory(const std::string& disk, uint64_t after, MemoryLocalKV& kv) const {
  return Visit(disk, after, segment.last_chunk_journal_sn, [&](const JournalRecord& r) -> Result {
    ChunkState old;
    auto found = kv.Get(r.id, old);
    if (!found.ok() && found.code != Code::kNotFound) return found;
    std::optional<ChunkState> state;
    if (found.ok()) state = old;
    auto applied = ChunkJournalReader::Apply(state, r);
    if (!applied.ok()) return applied;
    return state ? kv.Put(r.id, *state) : kv.EraseDeleted(r.id, r.logical_delete_sn);
  });
}

Result ChunkJournalReader::Header(int fd, const std::string& disk, JournalSegment& segment) {
  struct stat st {};
  if (::fstat(fd, &st) < 0) return IoUtil::Error("stat journal segment");
  if (!S_ISREG(st.st_mode) || st.st_size < off_t(kPageBytes) || st.st_size % kPageBytes)
    return IoUtil::Corrupt("incomplete journal segment or suffix; repair required");
  const uint64_t count = uint64_t(st.st_size) / kPageBytes - 1;
  alignas(kPageBytes) JournalFormat::Block block;
  ssize_t n;
  do {
    n = ::pread(fd, block.data(), block.size(), 0);
  } while (n < 0 && errno == EINTR);
  if (n < 0) return IoUtil::Error("read journal segment header");
  JournalRecord h;
  if (n != ssize_t(block.size()) ||
      !JournalFormat::Decode(block.data(), disk, MetadataEncoding::Get(block.data() + 48), h) || h.logical_delete_sn ||
      h.recheck_pending || h.id || h.length || h.seal_time || h.unique_id || h.options != ChunkCreateProfile{} ||
      h.status != ChunkStatus::Writable || count > JournalOptions::kMaxRecords ||
      count > UINT64_MAX - h.chunk_journal_sn)
    return IoUtil::Corrupt("journal segment identity, CRC, base chunk_journal_sn or length invalid");
  segment = {h.chunk_journal_sn, h.chunk_journal_sn + count};
  return {};
}

Result ChunkJournalReader::Scan(int fd, const std::string& disk, uint64_t base, uint64_t after, uint64_t through,
                                const Visitor& visit) {
  // Startup validates the retained journal even when a recent checkpoint shortens the replay suffix.
  // Batch long sequential reads without growing the checkpoint fiber stack. Under memory pressure the
  // original small buffer still verifies every record.
  constexpr size_t small_pages = 16, max_pages = (1U << 20) / kPageBytes;
  alignas(kPageBytes) std::array<char, small_pages * kPageBytes> local;
  size_t blocks_per_read = std::min<uint64_t>(through - after, max_pages);
  constexpr auto alignment = std::align_val_t{kPageBytes};
  const auto release = [](char* data) { ::operator delete(data, alignment); };
  std::unique_ptr<char, decltype(release)> heap(
      blocks_per_read > small_pages
          ? static_cast<char*>(::operator new(blocks_per_read* kPageBytes, alignment, std::nothrow))
          : nullptr,
      release);
  if (!heap) blocks_per_read = small_pages;
  char* const buffer = heap ? heap.get() : local.data();
  while (after < through) {
    const auto count = std::min<uint64_t>(through - after, blocks_per_read);
    const size_t bytes = count * kPageBytes;
    ssize_t n;
    do {
      n = ::pread(fd, buffer, bytes, off_t((after - base + 1) * kPageBytes));
    } while (n < 0 && errno == EINTR);
    if (n < 0) return IoUtil::Error("read journal prefix");
    if (n != ssize_t(bytes)) return IoUtil::Corrupt("short journal prefix");
    for (size_t i = 0; i < count; ++i) {
      JournalRecord record;
      if (!JournalFormat::Decode(buffer + i * kPageBytes, disk, ++after, record) ||
          (!record.logical_delete_sn && !record.unique_id))
        return {Code::kCorruption, "journal record CRC, identity, version or sequence mismatch at chunk_journal_sn=" +
                                       std::to_string(after)};
      auto status = visit(record);
      if (!status.ok()) return status;
    }
  }
  return {};
}

Result ChunkJournalReader::Visit(const std::string& disk, uint64_t after, uint64_t through,
                                 const Visitor& visit) const {
  if (after > through || through > segment.last_chunk_journal_sn)
    return IoUtil::Corrupt("journal prefix outside durable range");
  if (after == through) return {};
  std::vector<JournalSegment> archives;
  auto open_archive = [&](uint64_t end, IoUtil::Fd& fd, JournalSegment& found) -> Result {
    fd.value =
        ::openat(directory_fd, ArchiveName(end).c_str(), O_RDONLY | O_DIRECT | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (fd.value < 0)
      return errno == ENOENT ? IoUtil::Corrupt("missing journal segment in recovery chain")
                             : IoUtil::Error("open journal archive");
    auto status = Header(fd.value, disk, found);
    if (status.ok() && (found.last_chunk_journal_sn != end || found.base_chunk_journal_sn >= end))
      return IoUtil::Corrupt("discontinuous journal segment");
    return status;
  };
  for (auto end = segment.base_chunk_journal_sn; end > after;) {
    IoUtil::Fd fd;
    JournalSegment previous;
    auto status = open_archive(end, fd, previous);
    if (!status.ok()) return status;
    if (previous.base_chunk_journal_sn < through) archives.push_back(previous);
    end = previous.base_chunk_journal_sn;
  }
  for (auto it = archives.rbegin(); it != archives.rend(); ++it) {
    IoUtil::Fd fd;
    JournalSegment actual;
    auto status = open_archive(it->last_chunk_journal_sn, fd, actual);
    if (!status.ok()) return status;
    if (actual.base_chunk_journal_sn != it->base_chunk_journal_sn) return IoUtil::Corrupt("journal archive changed");
    const auto end = std::min(through, it->last_chunk_journal_sn);
    status = Scan(fd.value, disk, it->base_chunk_journal_sn, after, end, visit);
    if (!status.ok()) return status;
    after = end;
  }
  return Scan(active.value, disk, segment.base_chunk_journal_sn, after, through, visit);
}

Result ChunkJournalReader::Apply(std::optional<ChunkState>& old, const JournalRecord& r) {
  if (!r.ValidReplacement() || !ChunkState::ValidRecheck(r.status, r.recheck_pending))
    return IoUtil::Corrupt("invalid lifecycle record");
  if (r.logical_delete_sn) {
    if (r.status != ChunkStatus::LogicalDeleted || r.logical_delete_sn >= r.chunk_journal_sn || !old ||
        !old->NeedsReclaim() || old->chunk_journal_sn != r.logical_delete_sn)
      return IoUtil::Corrupt("physical_deleted does not match the current logical_deleted record");
    old.reset();
    return {};
  }
  if (r.install) {
    if (old || !ChunkFormat::ValidExtent(r.options.capacity, r.length))
      return IoUtil::Corrupt("installation requires an absent target");
    old.emplace(r.length, r.status, r.seal_time, r.chunk_journal_sn);
    static_cast<ReplicaControl&>(*old) = r.control;
    old->unique_id = r.unique_id;
    old->options = r.options;
    old->replacement = true;
    return {};
  }
  if (r.replaces_unique_id) {
    if (!old || !old->CanReplaceWith(r.control.target) || r.replaces_unique_id != old->unique_id ||
        old->options != r.options || !ChunkFormat::ValidExtent(r.options.capacity, r.length))
      return IoUtil::Corrupt("replacement does not match prior chunk instance");
    old.emplace(r.length, r.status, r.seal_time, r.chunk_journal_sn);
    static_cast<ReplicaControl&>(*old) = r.control;
    old->unique_id = r.unique_id;
    old->options = r.options;
    old->replacement = true;
    return {};
  }
  const bool replacement = old && old->status != ChunkStatus::LogicalDeleted && old->replacement;

  bool valid = false;
  if (!old)
    valid = r.status == ChunkStatus::Writable && !r.length && !r.seal_time;
  else
    switch (old->status) {
      case ChunkStatus::Writable:
        valid = r.status != ChunkStatus::Writable || r.control.pending_write || r.control.target.revision;
        break;
      case ChunkStatus::Frozen:
        valid = r.status.phase == ChunkPhase::Frozen ||
                (r.status == ChunkStatus::Sealed && old->target.revision && old->target == r.control.target &&
                 r.length == old->target.size && r.seal_time == old->target.time);
        break;
      case ChunkStatus::Sealed:
        valid = IsBroken(r.status) || r.status == ChunkStatus::LogicalDeleted ||
                (r.status == ChunkStatus::Sealed && r.control.target.revision && r.seal_time == old->seal_time &&
                 r.length == old->length);
        break;
      case ChunkStatus::BrokenNotAvailable:
        valid = r.status == ChunkStatus::LogicalDeleted || (r.status == old->status && r.control.target.revision);
        break;
      case ChunkStatus::BrokenReadOnly:
        valid = IsBroken(r.status) || r.status == ChunkStatus::LogicalDeleted ||
                (r.control.target.revision &&
                 (old->target == r.control.target || (old->WasSealed() && !old->target.revision &&
                                                      old->length == r.length && old->seal_time == r.seal_time)) &&
                 r.status == ChunkStatus::Sealed && r.length == r.control.target.size) ||
                (old->recheck_pending && old->CanRestoreAs(r.status) &&
                 (r.status == old->status.HealthyStatus() || r.status == ChunkStatus::Sealed));
        if (old->recheck_pending && old->WasSealed() && r.status == ChunkStatus::Sealed)
          valid = old->length == r.length && old->seal_time == r.seal_time;
        break;
      case ChunkStatus::LogicalDeleted:
        break;
    }
  if (r.recheck_pending &&
      (!old || r.status.HealthyStatus() != old->status ||
       (old->status == ChunkStatus::Sealed && (old->length != r.length || old->seal_time != r.seal_time))))
    valid = false;
  const bool new_freeze = old && old->status.phase == ChunkPhase::Unsealed && r.status.phase == ChunkPhase::Frozen;
  if (new_freeze)
    valid = !old->target.revision && !r.control.target.revision && !r.seal_time && !r.recheck_pending &&
            (old->status.health == r.status.health ||
             (old->pending_write && r.status.health == ReplicaHealth::BrokenReadOnly));
  if (old && IsBroken(r.status) &&
      ((!new_freeze && r.status.phase != old->status.phase) ||
       (old->WasSealed() && (old->length != r.length || old->seal_time != r.seal_time))))
    valid = false;
  if (old && !old->freeze.Empty() && r.status != ChunkStatus::LogicalDeleted && old->freeze != r.control.freeze)
    valid = false;
  if (old && old->freeze.Empty() && !r.control.freeze.Empty() && !new_freeze) valid = false;
  if (old && old->status.phase == ChunkPhase::Frozen) {
    if (r.status.phase != ChunkPhase::Frozen && r.status.phase != ChunkPhase::Sealed &&
        !(r.status == ChunkStatus::LogicalDeleted && !old->FreezeBlocksDelete()))
      valid = false;
    if (r.status.phase == ChunkPhase::Frozen &&
        ((r.length > old->length && !(old->pending_write && r.length == old->pending_end)) ||
         (r.length < old->length && (!r.control.target.revision || r.length != r.control.target.size))))
      valid = false;
  }
  if (old && old->status == ChunkStatus::BrokenReadOnly && r.status == ChunkStatus::BrokenReadOnly &&
      r.read_limit > old->read_limit)
    valid = false;
  if (old && old->status != ChunkStatus::LogicalDeleted && old->target.revision &&
      r.status != ChunkStatus::LogicalDeleted && r.control.target != old->target)
    valid = false;
  if (!valid || !ChunkFormat::ValidExtent(r.options.capacity, r.length) ||
      (old && old->status != ChunkStatus::LogicalDeleted &&
       (old->options != r.options || old->unique_id != r.unique_id)))
    return {Code::kCorruption, "invalid lifecycle transition or capacity: chunk=" + std::to_string(r.id) +
                                   " unique_id=" + std::to_string(r.unique_id) +
                                   " chunk_journal_sn=" + std::to_string(r.chunk_journal_sn) +
                                   " previous_disposition=" + (old ? std::to_string(old->status.Encode()) : "absent") +
                                   " next_disposition=" + std::to_string(r.status.Encode())};
  old.emplace(r.length, r.status, r.seal_time, r.chunk_journal_sn);
  static_cast<ReplicaControl&>(*old) = r.control;
  old->options = r.options;
  old->recheck_pending = r.recheck_pending;
  old->unique_id = r.unique_id;
  old->replacement = replacement;
  old->read_limit = r.read_limit;
  return {};
}
}  // namespace kyte::v2::local
