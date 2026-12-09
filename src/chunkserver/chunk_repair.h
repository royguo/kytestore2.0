#pragma once

#include <optional>

#include "chunkserver/local_chunk.h"
#include "client/repair_client.h"

namespace kyte::v2::local {

class RepairSources;

// An explicit request selects a repair kind. Maintenance selects one from
// observed damage and the authoritative sealed topology.
class ChunkRepairer {
 public:
  ChunkRepairer(LocalChunkStore& store, RepairTopologyClient& topology, ReplicaClient& peers)
      : store_(store), topology_(topology), peers_(peers) {}
  ChunkRepairer(LocalChunkStore& store, RepairTopologyClient& topology, ReplicaClient& peers,
                ChunkRepairOptions options)
      : ChunkRepairer(store, topology, peers) {
    store.ConfigureRepair(options);
  }
  const auto& Stats() const noexcept { return stats_; }
  // The durable queue lives on MS. CS keeps one owner-local wakeup and executes it on its repair fiber.
  void OnInstall(std::function<void()> notify) { notify_install_ = std::move(notify); }
  Result ScheduleInstall(uint64_t id);
  bool HasScheduledInstall() const { return pending_install_.has_value(); }
  Result RunScheduledInstall();
  Result Quarantine(uint64_t id, uint64_t revision, uint64_t observed_sn, IoDeadline deadline = {});
  Result Repair(const ChunkRepairRequest& request, ChunkRepairResult& output, IoDeadline deadline = {});
  Result RepairInBackground(const KVRecord& candidate);

 private:
  static bool RetryableFailure(Code code);
  Result ResolveTopology(uint64_t id, RepairTopology&, IoDeadline);
  Result Execute(const ChunkRepairRequest&, ChunkRepairResult&, IoDeadline, RepairTopology* resolved = nullptr);
  Result Run(const ChunkRepairRequest&, const ChunkState&, ChunkRepairResult&, IoDeadline, RepairTopology* resolved);
  Result RepairWithSources(const ChunkRepairRequest&, const ChunkState&, const DamageInfo&, RepairTopology&,
                           ChunkRepairResult&, IoDeadline);
  Result CompleteTail(const ChunkRepairRequest&, const ChunkState&, const RepairTopology&, RepairSources&,
                      uint64_t& staging_uid, ChunkRepairResult&, IoDeadline);
  Result CheckRepairTarget(uint64_t id, const ChunkState& selected) const;
  Result RepairPages(const ChunkRepairRequest&, const ChunkState&, const DamageInfo& remaining, const RepairTopology&,
                     RepairSources&, ChunkRepairResult&, IoDeadline);
  Result VerifyInPlaceStructure(uint64_t id, const ChunkState&, IoDeadline);
  Result VerifySealed(uint64_t id, const ChunkState&, const RepairTopology&, IoDeadline);
  Result ReplaceChunk(const ChunkRepairRequest&, const ChunkState&, const RepairTopology&, RepairSources&,
                      uint64_t& staging_uid, ChunkRepairResult&, IoDeadline);
  Result Transfer(const ChunkRepairRequest&, const ChunkState&, RepairSources&, uint64_t begin, uint64_t end,
                  uint64_t sequence, ChunkRepairResult&, IoDeadline, std::span<const DiscardedPages> discarded = {},
                  const ChunkState* prefix = nullptr);
  Result PageSequence(uint64_t id, const ChunkState&, uint64_t first, uint64_t end, uint64_t& sequence,
                      std::optional<uint64_t>& invalid_page, std::span<const DiscardedPages>, IoDeadline);
  std::optional<uint64_t> pending_install_;
  std::optional<std::pair<uint64_t, Result>> last_install_error_;
  std::function<void()> notify_install_;
  LocalChunkStore& store_;
  RepairTopologyClient& topology_;
  ReplicaClient& peers_;

  std::array<RecoveryWorkStats::ReplicaWork, kytestore::client::kRepairNames.size()> stats_{};
};
}  // namespace kyte::v2::local
