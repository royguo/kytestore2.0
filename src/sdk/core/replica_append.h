#pragma once

#include <array>

#include "kytestore/chunk_sdk.h"

namespace kytestore::blob {
enum class ReplicaAckPolicy { All, Majority };

struct ReplicaAppendDecision {
  uint64_t confirmed_end;     // End in bytes supported by the selected acknowledgment policy.
  size_t acknowledged;        // Number of independently validated receipts.
  bool accepted;              // The configured receipt threshold was met.
  bool needs_reconciliation;  // At least one replica still needs reconciliation.
};

// One writer owns the task and supplies one final receipt per target for this request.
// It can fan out IO concurrently using its existing SDK handles. The caller persists
// the chosen logical size/revision before asking any replica to seal.
class ReplicaAppendTask {
 public:
  ReplicaAppendTask(uint64_t chunk_id, uint64_t confirmed_end, ReplicaAckPolicy policy)
      : id_(chunk_id), end_(confirmed_end), policy_(policy) {}
  uint64_t ExpectOffset() const noexcept { return end_; }

  template <size_t N>
  ReplicaAppendDecision Decide(uint64_t expect_offset, uint64_t bytes,
                               const std::array<ChunkAppendResult, N>& replies) {
    static_assert(N > 0, "a replica set must contain a target");
    ReplicaAppendDecision decision{end_, 0, false, true};
    if (expect_offset != end_ || expect_offset > uint64_t(INT64_MAX) || bytes > uint64_t(INT64_MAX) - expect_offset)
      return decision;
    for (size_t i = 0; i < N; ++i) {
      const auto& r = replies[i];
      if (!r.ok()) continue;
      const auto& a = r.info;
      if (!a.server_replied || !a.unique_id || !a.node_id[0] || !a.disk_id[0] || a.chunk_id != id_ ||
          a.expect_offset != expect_offset || a.assigned_offset != expect_offset || a.request_length != bytes ||
          a.observed_eof < expect_offset + bytes || a.observed_eof > uint64_t(INT64_MAX))
        return decision;
      for (size_t j = 0; j < i; ++j)
        if (replies[j].ok() && std::string_view(replies[j].info.node_id) == a.node_id) return decision;
      ++decision.acknowledged;
    }
    decision.accepted = decision.acknowledged >= (policy_ == ReplicaAckPolicy::All ? N : N / 2 + 1);
    decision.needs_reconciliation = decision.acknowledged < N;
    if (decision.accepted) {
      end_ += bytes;
      decision.confirmed_end = end_;
    }
    return decision;
  }

 private:
  uint64_t id_, end_;
  ReplicaAckPolicy policy_;
};
}  // namespace kytestore::blob
