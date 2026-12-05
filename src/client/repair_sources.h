#pragma once
#include "chunkserver/repair_bandwidth.h"
#include "client/repair_client.h"
#include "protocol/rs_codec.h"

namespace kyte::v2::local {
// Resolves a verified stream of target bytes from the distributed repair decision.
class RepairSources {
 public:
  explicit RepairSources(RepairBandwidth& budget) : budget_(budget) {}
  bool SourceFailed() const { return failed_source_ != nullptr; }
  bool SelectAlternates(RepairTopology&, bool opened, std::vector<ReplicaLocation>& failures,
                        std::vector<ReplicaLocation>& rotated) const;
  Result Open(ReplicaClient&, const RepairTopology&, uint64_t id, IoDeadline);
  void Close() noexcept;
  Result Read(uint64_t offset, ChunkBuffer&, void (*yield)(), IoDeadline);

 private:
  Result ReadPrefix(uint64_t offset, std::span<const iovec>, size_t bytes, void (*yield)(), IoDeadline);
  Result OpenTail(ReplicaClient&, const RepairTopology&, IoDeadline);
  static bool Contains(std::span<const ReplicaLocation>, const ReplicaLocation&);
  const ReplicaLocation* NextMember(std::span<const ReplicaLocation>) const;
  static bool CanSupply(const RepairTopology&);
  static Result SourceError(Result, const ReplicaLocation&, uint64_t opened_uid = 0);
  Result OpenOne(ReplicaClient&, const RepairTopology&, const ReplicaLocation&, size_t slot, IoDeadline);
  Result ReadOne(size_t slot, uint64_t offset, std::span<const iovec>, IoDeadline);
  const ReplicaLocation* failed_source_ = nullptr;
  std::vector<const ReplicaLocation*> locations_{};
  std::vector<std::unique_ptr<ReplicaReader>> readers_;
  RepairBandwidth& budget_;
  size_t count_ = 0;
  protocol::RsDecoder codec_;
  uint64_t tail_at_ = UINT64_MAX;
  std::string tail_bytes_;
  std::array<iovec, RepairBandwidth::kQuantum / kPageBytes> prefix_iov_;
  std::vector<uint8_t> scratch_;
  std::array<iovec, RepairBandwidth::kQuantum / kPageBytes> iov_;
};

}  // namespace kyte::v2::local
