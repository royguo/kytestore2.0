#include "blob_io.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include <bit>

#include "metaserver/blob_validation.h"
#include "protocol/read_sources.h"

namespace kytestore::blob {
using namespace kyte::meta;
using kyte::protocol::ReadSources;

bool BlobIo::ReadAttempt::ReserveFaults() {
  if (faults.capacity()) return true;
  auto reservation = charge.Sibling();
  constexpr size_t per_fault = sizeof(Fault) + KYTESTORE_NODE_ID_MAX + KYTESTORE_DISK_ID_MAX + 64;
  if (!reservation.TryGrow(ReadMapInfo::kMaxSlots * per_fault)) return false;
  faults.reserve(ReadMapInfo::kMaxSlots);
  charge = std::move(reservation);
  return true;
}
void BlobIo::ReadAttempt::Fork(const ReadAttempt& parent) {
  charge = parent.charge.Sibling();
  slots = parent.slots;
  refreshed = parent.refreshed;
  if (!parent.faults.empty() && ReserveFaults()) {
    faults.assign(parent.faults.begin(), parent.faults.end());
    inherited = faults.size();
  }
}
void BlobIo::ReadAttempt::Merge(ReadAttempt& child) {
  if (child.refresh_reason && (!refresh_reason || child.refresh_reason == BlobMetrics::StaleSource))
    refresh_reason = child.refresh_reason;
  if (child.faults.size() == child.inherited || !ReserveFaults()) return;
  const auto count = std::min<size_t>(ReadMapInfo::kMaxSlots - faults.size(), child.faults.size() - child.inherited);
  auto start = child.faults.begin() + child.inherited;
  faults.insert(faults.end(), std::make_move_iterator(start), std::make_move_iterator(start + count));
}

uint64_t BlobIo::ReadAttempt::Eligible(const ReadSlice& slice, unsigned count, EcLayout ec) const {
  auto mask = slice.eligible_slots & ReadSources::Mask(count);
  if (faults.empty()) return mask;
  for (auto bits = mask; bits; bits &= bits - 1) {
    const auto slot = std::countr_zero(bits);
    const auto source = slice.Source(slot);
    const bool redo = slice.tail && slot >= ec.data_units + ec.parity_units;
    const auto start = redo ? slice.tail->redo_start : slice.offset;
    const auto end = redo ? slice.tail->redo_end : start + slice.length;
    for (const auto& f : faults) {
      if (f.disk != source.target) continue;
      const bool same_unit = f.chunk == source.id && f.uid == source.uid;
      const bool overlaps = start < f.offset + f.length && f.offset < end;
      if (f.scope == ReadSources::FaultScope::Disk
              ? (!refreshed || same_unit)
              : same_unit && (f.scope == ReadSources::FaultScope::Instance || overlaps)) {
        mask &= ~ReadSources::Bit(slot);
        break;
      }
    }
  }
  return mask;
}

void BlobIo::ReadAttempt::Observe(const ReadSlice::Unit& unit, uint64_t offset, uint64_t length, const Status& s,
                                  bool cooling) {
  if (!ReadSources::SourceFailure(s.code) || s.cause_code == KYTESTORE_BUSY) {
    // The SDK could not try this route, so a different map cannot explain the failure.
    refresh_reason.reset();
    return;
  }
  if (refresh_reason && ReadSources::Stale(s.code)) refresh_reason = BlobMetrics::StaleSource;
  if (cooling) {
    skipped = true;
    return;
  }
  const auto scope = ReadSources::Scope(s.code);
  if (faults.size() < ReadMapInfo::kMaxSlots && ReserveFaults())
    faults.push_back({unit.target, unit.id, unit.uid, offset, length, scope});
}

Status BlobIo::ReadSliceData(ReadAttempt& request, const ReadSlice& slice, ReplicaType type, EcLayout ec, size_t count,
                             uint64_t local, char* out, const VerifiedRead* verified) {
  const auto deadline = BlobDeadline::Current();
  const uint64_t eligible_slots = request.Eligible(slice, count, ec);
  if (!eligible_slots) return {KYTESTORE_UNAVAILABLE, "no eligible source for the requested extent"};
  const unsigned primary = !BlobValidation::IsEc(type) ? disks_.Prefer(slice, eligible_slots) : slice.slot;
  const uint64_t alternatives = eligible_slots & ~ReadSources::Bit(primary);
  Status first;
  const bool tried_primary = eligible_slots & ReadSources::Bit(primary);
  if (tried_primary) {
    // Leave an alternative time to complete even if the primary never answers.
    const auto remaining = deadline.Remaining();
    const auto direct = alternatives ? remaining / 2 : remaining - (request.refreshed ? 0 : remaining / 4);
    BlobDeadline attempt(deadline.Capped(direct));
    bool cooling = false;
    const auto source = slice.Source(primary);
    first = disks_.Read(id_, source, slice.offset, out, slice.length, request.probe, cooling, request.slots.get(),
                        CacheRevision(slice, slice.offset, slice.length));
    if (first.ok()) {
      runtime_->metrics.Served(BlobMetrics::Direct);
      return {};
    }
    request.Observe(source, slice.offset, slice.length, first, cooling);
    if (!alternatives || deadline.Expired()) return first;
  } else if (deadline.Expired()) {
    return {KYTESTORE_UNAVAILABLE, "primary does not cover the adopted extent"};
  }
  auto result = RunRecoveryRead(request, slice, type, ec, local, alternatives, out, verified);
  // An exhausted source set adds no diagnostic information to a real primary error.
  if (result.code == KYTESTORE_UNAVAILABLE && tried_primary) return first;
  return result;
}
}  // namespace kytestore::blob
#endif
