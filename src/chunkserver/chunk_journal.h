#pragma once
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "chunkserver/chunk_types.h"
#include "chunkserver/local_chunk.h"
#include "service/chunkserver_options.h"
namespace kyte::v2::local {
class PhotonChunkMetaCheckpoint;
// Lifecycle-only journal. Each acknowledged Append is O_DIRECT + fdatasync.
// All methods belong to the creating Photon owner. Disk operations happen on
// a dedicated worker; callers yield cooperatively, never wait on an OS mutex.
// No caller may remain active at destruction. Replay is startup/control-plane.
class PhotonChunkJournal final : public ChunkLifecycle {
 public:
  // Production callers permit creation only while bootstrapping a new store.
  PhotonChunkJournal(std::string directory, std::string disk_id, JournalOptions options = {},
                     bool create_if_missing = true);
  ~PhotonChunkJournal();
  PhotonChunkJournal(const PhotonChunkJournal&) = delete;
  PhotonChunkJournal& operator=(const PhotonChunkJournal&) = delete;
  Result Ready() const;
  Result Append(JournalRecord& record);
  Result Persist(std::uint64_t id, ChunkState& state) override;
  Result Install(uint64_t id, ChunkState& state) override;
  Result Replace(uint64_t id, uint64_t old_uid, ChunkState& state) override;
  Result PhysicalDelete(uint64_t id, uint64_t delete_chunk_journal_sn) override;
  void OnMaintenance(std::function<void()> segment_full, std::function<void()> checkpoint_published);
  Result AdmitChange() const override;
  void SetSegmentRecords(uint64_t records);
  bool NeedsCheckpoint() const;
  Result RecoverDirectory(MemoryLocalKV&, uint64_t& generation);
  Result PruneObsolete(const std::atomic<bool>& stopping);
  const JournalMaintenanceStats& Maintenance() const;
  Result Replay(std::uint64_t after_chunk_journal_sn, std::vector<JournalRecord>& records);
  JournalAnchor Anchor() const;
  Result PublishChunkMetaCheckpoint(MemoryLocalKV& kv, PhotonChunkMetaCheckpoint& snapshot, std::uint64_t generation,
                                    std::size_t batch_records = ChunkMetaCheckpointOptions{}.batch_records);
  void BindChunkMetaCheckpoint(MemoryLocalKV* kv, PhotonChunkMetaCheckpoint* chunk_meta_checkpoint);
  std::uint64_t LastChunkJournalSn() const override;

 private:
  Result PublishInstance(uint64_t id, ChunkState& state, uint64_t replaces, bool install);
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace kyte::v2::local
