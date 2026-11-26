#pragma once

#include "kyte/meta/store.h"

namespace kyte::meta {
struct FrozenTailPlan {
  enum class Step { Wait, Adopt, Verify, Previous };
  Step step = Step::Wait;
  uint64_t prefix = 0, end = 0, redo_end = 0, probe_slots = 0, eligible = 0;
  std::optional<ReadTail> proof;
  uint64_t DataEnd(const ChunkPlan&, size_t slot) const;
};

// Only receipts from this original placement can vote. Counts never shrink when a disk disappears.
class FrozenQuorum {
 public:
  static bool Healthy(const GroupRecord&, size_t slot);
  static bool Replicas(const GroupRecord&, uint64_t& end, uint64_t& eligible, Digest& digest);
  static FrozenTailPlan Uaw(const GroupRecord&);
  static bool CoversTail(const ChunkPlan&, const ReadTail&, uint64_t sources);
  static bool Stripes(const GroupRecord&, uint64_t& stripe_count, uint64_t& eligible);
};
}  // namespace kyte::meta
