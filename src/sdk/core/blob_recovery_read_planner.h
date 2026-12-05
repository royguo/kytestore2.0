#pragma once
#include "kytestore/cpp/status.h"
#include "metaserver/types.h"

namespace kytestore::blob {
// Foreground reads operate on one adopted extent. The caller supplies map eligibility, verified bytes, RPC
// credits and timer events. Connection affinity orders equivalent sources at the transport boundary.
class BlobRecoveryReadPlanner {
 public:
  enum class Mode { Replica, FormalEc, UawTail };
  static Mode Classify(ReplicaType, const kyte::meta::ReadSlice&, uint64_t local) noexcept;

  struct Source {
    unsigned row;     // Equation supplied to the decoder, or the copy ordinal for replication.
    unsigned slot;    // Physical slot in the current MS placement.
    uint64_t offset;  // First byte in this source Chunk.
    size_t length;    // Number of physical bytes to fetch from this source.
    bool redo;        // The wire bytes contain the published redo window for this parity equation.
  };
  struct Plan {
    Mode mode = Mode::Replica;                   // Redundancy protecting the requested extent.
    EcLayout ec{};                               // Adopted stripe geometry, empty for replication.
    uint64_t candidates = 0;                     // Bit i permits an RPC to physical slot i.
    uint64_t local_rows = 0;                     // Equation bits already verified (formal EC) or implied zero (tail).
    uint64_t offset = 0;                         // Direct unit-relative offset in bytes.
    size_t length = 0;                           // Requested length in direct unit bytes.
    const kyte::meta::ReadTail* tail = nullptr;  // Adopted partial-stripe proof, borrowed for this read only.
    unsigned Required() const noexcept { return mode == Mode::Replica ? 1U : ec.data_units; }
    // The slot must be present in candidates.
    Source Range(unsigned slot) const noexcept;
  };
  // alternatives excludes the attempted primary. verified_rows describes exact bytes from this same adopted extent.
  static Status Build(ReplicaType, EcLayout, const kyte::meta::ReadSlice&, uint64_t local, uint64_t alternatives,
                      uint64_t verified_rows, Plan&);

  struct Progress {
    uint64_t unissued = 0;   // Bit i is set until the coordinator submits physical slot i.
    size_t pending = 0;      // Submitted sources whose replies have not been consumed.
    size_t verified = 0;     // Independent rows available, including the plan's local rows.
    size_t rejected_at = 0;  // Verified row count last rejected by the UAW digest, zero before rejection.
  };
  enum class Action { Issue, Wait, WaitForSpare, UseVerified, Exhausted, Expired };
  struct Decision {
    Action action;         // Coordinator operation permitted at this point.
    uint64_t choices = 0;  // For Issue, physical slots with equal policy priority; affinity breaks ties.
  };
  static constexpr uint64_t kSpareDelayUs = 2000;
  // A spare timer admits at most one extra equation. A rejected quorum needs one new verified row before decoding.
  static Decision Next(const Plan&, const Progress&, size_t rpc_limit, bool spare_due, bool expired) noexcept;
};
}  // namespace kytestore::blob
