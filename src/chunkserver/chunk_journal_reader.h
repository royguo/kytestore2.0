#pragma once
#include <functional>

#include "chunkserver/io_util.h"

namespace kyte::v2::local {
class MemoryLocalKV;
// A read-only descriptor pins the active inode. Closed segments are immutable
// and retention keeps every segment past the previous checkpoint cutoff.
class ChunkJournalReader {
 public:
  using Visitor = std::function<Result(const JournalRecord&)>;
  IoUtil::Fd active;
  int directory_fd = -1;
  JournalSegment segment;
  static std::string ArchiveName(uint64_t end);
  static Result Header(int fd, const std::string& disk, JournalSegment& segment);
  Result ReadCheckpointHead(const std::string& disk, ChunkMetaCheckpointHead& head) const;
  Result ReplayDirectory(const std::string& disk, uint64_t after, MemoryLocalKV& kv) const;
  Result Visit(const std::string& disk, uint64_t after, uint64_t through, const Visitor& visit) const;
  static Result Apply(std::optional<ChunkState>& state, const JournalRecord& record);

 private:
  static Result Scan(int fd, const std::string& disk, uint64_t base, uint64_t after, uint64_t through,
                     const Visitor& visit);
};
}  // namespace kyte::v2::local
