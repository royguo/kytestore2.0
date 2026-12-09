#pragma once

#include <array>
#include <cstddef>
#include <optional>
#include <span>
#include <vector>

#include "metaserver/group_claim_policy.h"
#include "metaserver/store.h"
#include "physical_admission.h"

namespace kyte::meta {
// Local inputs and output for one coordinator. The Ready cursor carries progress across scans.
// In-flight disks are sampled each turn and the packet plan is rebuilt for each claim transaction.
struct WorkClaimWindow {
  using Target = kytestore::ChunkServerTarget;
  struct Packet {
    Target disk;                         // Stable node and disk identity shared by all tickets in this RPC.
    size_t entries;                      // Number of tickets already assigned to this packet.
    bool batch;                          // True when the packet accepts other first-attempt, UID-bound ordinary Seals.
    PhysicalAdmission::Permit permit{};  // Shared disk capacity held until dispatch completes or the claim is dropped.
  };
  PhysicalAdmission* admission = nullptr;  // Process-wide disk limits when multiple coordinators claim in parallel.
  std::optional<unsigned> bucket;          // Target Group bucket. A single coordinator can scan the global due index.
  std::vector<Target> busy;                // One target per RPC still executing from preceding claims.
  size_t free_lanes = 0;                   // Execution lanes immediately available on this MS.
  StoreKey next{Table::Ready};             // Inclusive Ready key at which the next indexed scan starts.
  uint64_t through_us = 0;      // Sweep ceiling in metastore microseconds, clamped to its clock. Zero starts a sweep.
  std::vector<Packet> packets;  // New RPCs ordered by their first accepted ticket in the due scan.
  std::vector<size_t> assignment;  // Packet index of each accepted ticket in claim order.

  // An existing index joins a packet, packets.size() starts one, and nullopt leaves the ticket eligible.
  static std::optional<size_t> SelectPacket(std::span<const Target> busy, std::span<const Packet> packets,
                                            size_t free_lanes, const Target& target, bool batch);
  bool Assign(const ReplicaWork& work);
};

// Each coordinator visits its assigned buckets round-robin. A full idle sweep triggers one sleep;
// a partial page retains the original database-time cutoff even while other buckets make progress.
class WorkClaimSweep {
 public:
  WorkClaimSweep(unsigned id, unsigned workers) : id_(id), workers_(workers), bucket_(id) {}
  void Start(WorkClaimWindow& window) const;
  bool Advance(const WorkClaimWindow& window, bool has_more);

 private:
  struct Cursor {
    StoreKey next{Table::Ready};  // Inclusive due time and task ID in this bucket.
    uint64_t through_us = 0;      // Database time at the start of this bucket's current sweep.
  };
  const unsigned id_;
  const unsigned workers_;
  unsigned bucket_;
  unsigned idle_ = 0;
  std::array<Cursor, GroupClaimPolicy::kBuckets> cursors_;
};
}  // namespace kyte::meta
