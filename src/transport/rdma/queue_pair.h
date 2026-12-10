#pragma once

#include <algorithm>

#include "kytestore/transport.h"

namespace kytestore::wire::rdma {
// TransferPages holds one allocation at a time and yields between batches.
inline constexpr unsigned kPlacementPages = 64;

struct QueuePairOptions {
  unsigned max_sge = 0;                    // CS scatter ceiling per WR. Zero selects the device and batch limit.
  unsigned direct_depth = 0;               // Desired outstanding WRs per direction. Zero fits one contiguous batch.
  unsigned block_pages = kPlacementPages;  // Derived from the storage backend's request allocation granularity.
  QueuePairOptions ForPeer(kytestore_rdma_params_t peer) const {
    const auto combine = [](unsigned cs, unsigned sdk) { return cs && sdk ? std::min(cs, sdk) : std::max(cs, sdk); };
    return {combine(max_sge, peer.max_sge), combine(direct_depth, peer.direct_depth), block_pages};
  }
};

struct QueuePairPlan {
  unsigned read_sge = 0;     // Local CS fragments per RDMA READ. Zero disables the direction.
  unsigned write_sge = 0;    // Local CS fragments per RDMA WRITE. Zero disables the direction.
  unsigned read_depth = 0;   // Outstanding RDMA READs permitted on the initiator.
  unsigned write_depth = 0;  // Outstanding RDMA WRITEs permitted on the initiator.
  unsigned Slots() const { return std::max(read_depth, write_depth); }
  unsigned SendSge() const { return std::max({1U, read_sge, write_sge}); }
};

struct QueuePairLimits {
  unsigned send_sge = 0;      // Maximum local SGEs the CS may put on its SQ.
  unsigned read_sge = 0;      // Additional local scatter limit for RDMA READ.
  unsigned read_depth = 0;    // Device's initiator READ resources per QP.
  unsigned peer_depth = 0;    // SDK responder resources advertised through RDMA CM.
  unsigned direct_slots = 0;  // SQ/CQ room after reserving stream and control entries.
  QueuePairPlan Select(const QueuePairOptions& options, unsigned modes) const;
};
}  // namespace kytestore::wire::rdma
