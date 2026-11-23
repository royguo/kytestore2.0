#pragma once

#include "kyte/local_chunk.h"
#include "kyte/repair_client.h"
#include <optional>

namespace kyte::v2::local {

// An explicit request selects a repair kind. Maintenance selects one from
// observed damage and the authoritative sealed topology.
class ChunkRepairer {
 public:
  ChunkRepairer(LocalChunkStore& store, RepairTopologyClient& topology,ReplicaClient& peers)
      : store_(store),topology_(topology),peers_(peers) {}
  ChunkRepairer(LocalChunkStore& store, RepairTopologyClient& topology,ReplicaClient& peers,ChunkRepairOptions options)
      : ChunkRepairer(store,topology,peers) { store.ConfigureRepair(options); }
  const auto& Stats() const noexcept { return stats_; }
  Result Quarantine(uint64_t id,uint64_t revision,uint64_t observed_sn,IoDeadline deadline={});
  Result Repair(const ChunkRepairRequest& request,ChunkRepairResult& output,IoDeadline deadline={});
  Result RepairInBackground(const KVRecord& candidate);
 private:
  class Sources;
  static bool RetryableFailure(Code code);
  Result ResolveTopology(uint64_t id,RepairTopology&,IoDeadline);
  Result Execute(const ChunkRepairRequest&,ChunkRepairResult&,IoDeadline,RepairTopology* resolved=nullptr);
  Result Run(const ChunkRepairRequest&,const ChunkState&,ChunkRepairResult&,IoDeadline,RepairTopology* resolved);
  Result RepairWithSources(const ChunkRepairRequest&,const ChunkState&,const DamageInfo&,RepairTopology&,ChunkRepairResult&,IoDeadline);
  Result CompleteTail(const ChunkRepairRequest&,const ChunkState&,const RepairTopology&,Sources&,uint64_t& staging_uid,ChunkRepairResult&,IoDeadline);
  Result CheckRepairTarget(uint64_t id,const ChunkState& selected) const;
  Result RepairPages(const ChunkRepairRequest&,const ChunkState&,const DamageInfo& remaining,const RepairTopology&,Sources&,ChunkRepairResult&,IoDeadline);
  Result VerifyInPlaceStructure(uint64_t id,const ChunkState&,IoDeadline);
  Result VerifySealed(uint64_t id,const ChunkState&,const RepairTopology&,IoDeadline);
  Result ReplaceChunk(const ChunkRepairRequest&,const ChunkState&,const RepairTopology&,Sources&,uint64_t& staging_uid,ChunkRepairResult&,IoDeadline);
  Result Transfer(const ChunkRepairRequest&,const ChunkState&,Sources&,uint64_t begin,uint64_t end,
                  uint64_t sequence,ChunkRepairResult&,IoDeadline,std::span<const DiscardedPages> discarded={},const ChunkState* prefix=nullptr);
  Result PageSequence(uint64_t id,const ChunkState&,uint64_t first,uint64_t end,uint64_t& sequence,
                      std::optional<uint64_t>& invalid_page,std::span<const DiscardedPages>,IoDeadline);
  LocalChunkStore& store_;
  RepairTopologyClient& topology_;
  ReplicaClient& peers_;

  std::array<RecoveryWorkStats::ReplicaWork,kytestore::client::kRepairNames.size()> stats_{};
};
}
