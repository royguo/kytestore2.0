#pragma once

#include "metaserver/store.h"

namespace kyte::meta {
struct FrozenTailPlan {
  enum class Step { Wait, Adopt, Verify, Previous };
  Step step = Step::Wait;         // Next step in the frozen-tail decision.
  uint64_t prefix = 0;            // Group-relative whole-stripe prefix supported by frozen data rows, in bytes.
  uint64_t end = 0;               // Proposed group-relative logical end in bytes.
  uint64_t redo_end = 0;          // Common physical redo end to inspect in bytes.
  uint64_t probe_slots = 0;       // Mask of slots requiring another observation.
  uint64_t eligible = 0;          // Mask of sources eligible for the decision.
  std::optional<ReadTail> proof;  // Identity and digest of the proposed tail.
  uint64_t DataEnd(const ChunkPlan&, size_t slot) const;
};

// Only receipts from this original placement can vote. Counts never shrink when a disk disappears.
class FrozenQuorum {
 public:
  static bool Healthy(const GroupRecord&, size_t slot);
  // True once every possible nonempty Append must touch a durably frozen unit of this writer.
  static bool BlocksAppend(const GroupRecord&);
  static bool EmptyPrivate(const GroupRecord&);
  static bool Replicas(const GroupRecord&, uint64_t& end, uint64_t& eligible, Digest& digest);
  static FrozenTailPlan Uaw(const GroupRecord&);
  static bool CoversTail(const ChunkPlan&, const ReadTail&, uint64_t sources);
  static bool Stripes(const GroupRecord&, uint64_t& stripe_count, uint64_t& eligible);
};
}  // namespace kyte::meta
