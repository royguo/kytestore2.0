#include "blob_recovery_read_planner.h"

#include <bit>

#include "kyte/protocol/read_sources.h"
#include "kyte/protocol/uaw_redo.h"

namespace kytestore::blob {
using kyte::meta::BlobValidation;
using kyte::meta::ReadSlice;
using kyte::protocol::ReadSources;

BlobRecoveryReadPlanner::Mode BlobRecoveryReadPlanner::Classify(ReplicaType type, const ReadSlice& slice,
                                                                uint64_t local) noexcept {
  if (type == ReplicaType::Replica) return Mode::Replica;
  return type == ReplicaType::EcUaw && slice.tail && local >= slice.tail->parity_prefix ? Mode::UawTail
                                                                                        : Mode::FormalEc;
}

Status BlobRecoveryReadPlanner::Build(ReplicaType type, EcLayout ec, const ReadSlice& slice, uint64_t local,
                                      uint64_t alternatives, uint64_t verified_rows, Plan& plan) {
  const auto mode = Classify(type, slice, local);
  plan = {mode, ec, alternatives & slice.eligible_slots, 0, slice.offset, slice.length};
  if (mode != Mode::Replica) {
    const unsigned k = ec.data_units, p = ec.parity_units;
    if (!BlobValidation::ValidEc(ec, type) || slice.slot >= k)
      return {KYTESTORE_CORRUPTION, "invalid recovery read geometry"};
    const auto target = ReadSources::Bit(slice.slot);
    if (mode == Mode::FormalEc) {
      plan.local_rows = verified_rows & ReadSources::Mask(k) & slice.eligible_slots & ~target;
      plan.candidates &= ReadSources::Mask(k + p) & ~target & ~plan.local_rows;
    } else {
      const auto& cut = *slice.tail;
      if (cut.protected_end <= cut.parity_prefix || local > cut.protected_end ||
          slice.length > cut.protected_end - local)
        return {KYTESTORE_CORRUPTION, "invalid published UAW extent"};
      const auto used = cut.protected_end - cut.parity_prefix;
      if (used >= ec.stripe_size_bytes || !kyte::protocol::UawRedo::ValidWindow(ec, cut.redo_start, cut.redo_end))
        return {KYTESTORE_CORRUPTION, "invalid published UAW window"};
      plan.tail = &cut;
      const auto packet = ec.stripe_size_bytes / k;
      const auto present = ReadSources::Mask((used + packet - 1) / packet);
      plan.local_rows = ReadSources::Mask(k) & ~present;
      // Redo slot k+p+i supplies equation k+i. Formal parity describes earlier, completed stripes.
      plan.candidates &= (present & ~target) | (ReadSources::Mask(p) << (k + p));
    }
  }
  const unsigned available = std::popcount(plan.local_rows) + std::popcount(plan.candidates);
  if (available < plan.Required()) return {KYTESTORE_UNAVAILABLE, "insufficient eligible recovery read sources"};
  return {};
}

BlobRecoveryReadPlanner::Source BlobRecoveryReadPlanner::Plan::Range(unsigned slot) const noexcept {
  if (!tail) return {slot, slot, offset, length, false};
  const unsigned k = ec.data_units, p = ec.parity_units;
  if (slot >= k + p) return {slot - p, slot, tail->redo_start, tail->redo_end - tail->redo_start, true};
  const uint64_t packet = ec.stripe_size_bytes / k;
  const auto used = tail->protected_end - tail->parity_prefix;
  return {slot, slot, tail->parity_prefix / k, std::min(packet, used - slot * packet), false};
}

BlobRecoveryReadPlanner::Decision BlobRecoveryReadPlanner::Next(const Plan& plan, const Progress& progress,
                                                                size_t rpc_limit, bool spare_due,
                                                                bool expired) noexcept {
  if (expired) return {Action::Expired};
  const auto required = plan.Required();
  if (progress.verified >= required && progress.verified > progress.rejected_at) return {Action::UseVerified};
  const auto limit = plan.mode == Mode::Replica ? std::min(size_t{1}, rpc_limit) : rpc_limit;
  const auto needed = progress.verified < required ? required - progress.verified : 1;
  const auto choices = plan.candidates & progress.unissued;
  const bool has_spare = choices && progress.pending < limit;
  if (has_spare && (progress.pending < needed || spare_due)) return {Action::Issue, choices};
  if (!progress.pending) return {Action::Exhausted};
  return {has_spare ? Action::WaitForSpare : Action::Wait};
}
}  // namespace kytestore::blob
