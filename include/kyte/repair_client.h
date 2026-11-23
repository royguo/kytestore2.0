#pragma once
#include "kyte/chunk_types.h"
#include "kyte/io_deadline.h"
#include <memory>
#include <sys/uio.h>

namespace kyte::v2::local {
using kytestore::client::RepairKind;
using kytestore::client::ChunkRepairRequest;
using kytestore::client::ChunkRepairResult;
struct ReplicaLocation {
  std::string host;
  uint16_t port=0,shard=KYTESTORE_NO_EC_SHARD;
  uint64_t chunk_id=0;
  kytestore::ChunkServerTarget target;
  bool SameReplica(const ReplicaLocation& other) const {
    if(chunk_id!=other.chunk_id || shard!=other.shard) return false;
    if(!target.Empty() || !other.target.Empty()) return target==other.target;
    return host==other.host && port==other.port;
  }
};
struct RepairTopology {
  uint64_t length=0,seal_time=0;
  ChunkStatus final_state=ChunkStatus::Sealed;
  ChunkCreateProfile options;
  std::vector<ReplicaLocation> sources;
  uint64_t revision=0;
  // Complete MS discard decision for this sealed target, in logical data pages.
  std::vector<DiscardedPages> discarded;
  static constexpr size_t kMaxDiscardRanges=1024;
  bool SameTarget(const RepairTopology& next) const {
    return revision==next.revision && options==next.options && final_state==next.final_state &&
           length==next.length && seal_time==next.seal_time && discarded==next.discarded;
  }
  bool ValidDiscardRanges() const noexcept {
    if(discarded.empty()) return true;
    if(!revision || final_state!=ChunkStatus::Sealed || !length || discarded.size()>kMaxDiscardRanges) return false;
    const auto tail=DiscardedPages::InteriorPages(length);
    uint64_t end=0;
    for(const auto& range:discarded) {
      if(!range.count || range.first<end || range.first>=tail || range.count>tail-range.first) return false;
      end=range.first+range.count;
    }
    return true;
  }
};
// Donor locations may change during repair. The sealed target must stay identical.
// Each source binds its own physical instance when the target opens a read view.
class RepairTopologyClient {
 public:
  virtual ~RepairTopologyClient()=default;
  // Success includes both topology and the full discard list from one snapshot.
  // An empty list authorizes retaining every page. Unknown authority returns an error.
  virtual Result Resolve(uint64_t id,RepairTopology& topology,IoDeadline deadline)=0;
};
// An open reader owns one immutable source view until destruction.
class ReplicaReader {
 public:
  virtual ~ReplicaReader()=default;
  kytestore::client::ReplicaDescriptor descriptor;
  virtual Result Read(uint64_t offset,std::span<const iovec> output,IoDeadline deadline)=0;
};
class ReplicaClient {
 public:
  virtual ~ReplicaClient()=default;
  virtual Result Open(const ReplicaLocation& source,std::unique_ptr<ReplicaReader>& reader,IoDeadline deadline)=0;
};
class TcpReplicaClient final : public ReplicaClient {
 public:
  explicit TcpReplicaClient(class RootServerClient* root=nullptr):root_(root) {}
  Result Open(const ReplicaLocation&,std::unique_ptr<ReplicaReader>&,IoDeadline) override;
 private:
  RootServerClient* root_;
};

}
