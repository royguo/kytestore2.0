#pragma once
#include "control_disks.h"
#include "kyte/io_deadline.h"
#include "kyte/meta/store.h"
#include "kyte/root/client.h"
#include "kytestore/chunk_sdk.h"

namespace kyte::meta {
// The physical maintenance adapter only acknowledges effects that a CS proves
// for the exact local instance selected by the metadata decision.
class ChunkControl final : public ChunkControlClient {
 public:
  ChunkControl(root::RootServerClient& roots, std::string seeds, PhysicalWorkLimits limits)
      : roots_(roots), disks_(roots, std::move(seeds), limits) {}
  void ConnectionMetrics(protocol::OpenMetricsCounters& out) const override { disks_.Metrics(out); }
  Status SealBatch(const Call&, const ReplicaSlot&, std::span<const kytestore::protocol::DiskSeal>, uint64_t&) override;
  Status ApplyWork(const Call&, const ReplicaWork&, WorkEvidence&) override;
  Status InspectTail(const Call&, const ChunkPlan&, uint64_t& upper_bound) override;
  Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) override;
  Status ListReplicaInventory(const Call&, const DiskSession&, uint64_t, std::optional<uint64_t>, uint32_t,
                              InventoryPage&) override;

 private:
  static bool EndpointUnavailable(const kytestore::client::Result&);
  Status VerifyTail(const Call&, const ReplicaWork&, const VerifyTailWork&, WorkEvidence&);
  Status InspectBinding(const Call&, const ReplicaWork&, const v2::local::IoDeadline&, WorkEvidence&);
  static Status ReplicaDigest(kytestore::ChunkSdk&, uint64_t id, uint64_t uid, uint64_t begin, uint64_t end, Digest&);
  root::RootServerClient& roots_;
  ControlDisks disks_;
};
}  // namespace kyte::meta
