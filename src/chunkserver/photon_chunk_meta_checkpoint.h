#pragma once
#include <functional>
#include <memory>
#include <string>

#include "chunkserver/local_chunk.h"

namespace kyte::v2::local {
class PhotonChunkJournal;
class ChunkJournalReader;
// Owner-thread API. Dump yields its Photon fiber while a dedicated OS worker
// writes immutable batches. Never transfers live LocalKV references to worker.
// Callers must finish Dump before destruction. A bound journal supplies a stable
// lifecycle cutoff. Observed lengths remain hints, never data-ACK boundaries.
class PhotonChunkMetaCheckpoint {
 public:
  PhotonChunkMetaCheckpoint(std::string directory, std::string disk_id);
  ~PhotonChunkMetaCheckpoint();
  PhotonChunkMetaCheckpoint(const PhotonChunkMetaCheckpoint&) = delete;
  PhotonChunkMetaCheckpoint& operator=(const PhotonChunkMetaCheckpoint&) = delete;
  Result Dump(MemoryLocalKV& kv, std::uint64_t generation,
              std::size_t batch_records = ChunkMetaCheckpointOptions{}.batch_records);
  // Bind the source of the durable prefix and owner-side writable length hints.
  // Both journal and kv must outlive this checkpoint.
  void BindJournal(PhotonChunkJournal& journal, MemoryLocalKV& kv);
  // Startup/retention readers use fixed-size batches, never a full decoded vector.
  static Result InspectLatest(const std::string& directory, const std::string& disk_id, ChunkMetaCheckpointInfo&,
                              size_t max_records = MetadataOptions::kMaxRecords);
  static Result Inspect(const std::string& path, const std::string& disk_id, ChunkMetaCheckpointInfo&,
                        size_t max_records = MetadataOptions::kMaxRecords);
  // Build an unpublished directory; failure leaves output and info unchanged.
  static Result Load(const std::string& path, const std::string& disk_id, MemoryLocalKV& output,
                     ChunkMetaCheckpointInfo&, const JournalAnchor* expected = nullptr);

 private:
  friend class PhotonChunkJournal;
  static Result Read(const std::string&, const std::string&, ChunkMetaCheckpointInfo&, size_t, MemoryLocalKV*,
                     const JournalAnchor*, const std::function<Result(const KVRecord&)>& visitor = {});
  Result Build(MemoryLocalKV&, const ChunkJournalReader&, ChunkMetaCheckpointHead, size_t, uint64_t& records);
  Result WriteSnapshot(MemoryLocalKV&, std::uint64_t generation, std::size_t batch_records,
                       std::uint64_t lifecycle_chunk_journal_sn, bool retain_two,
                       uint64_t* published_records = nullptr);
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace kyte::v2::local
