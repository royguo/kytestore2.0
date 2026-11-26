#include "blob_io.h"
#include "blob_read_batch.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include <bit>
#include <cstring>

#include "kyte/meta/blob_validation.h"
#include "kyte/protocol/read_sources.h"
#include "kyte/protocol/uaw_tail.h"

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
  auto eligible = [&](size_t i) { return (eligible_slots & (UINT64_C(1) << i)) != 0; };
  const unsigned primary =
      !BlobValidation::IsEc(type) && eligible_slots ? disks_.Prefer(slice, eligible_slots) : slice.slot;
  uint64_t alternatives = eligible_slots & ~ReadSources::Bit(primary);
  bool cooling = false;
  Status first{KYTESTORE_UNAVAILABLE, "primary does not cover the adopted extent"};
  if (eligible(primary)) {
    // Leave an alternative time to complete even if the primary never answers.
    const auto remaining = deadline.Remaining();
    const auto direct = alternatives ? remaining / 2 : remaining - (request.refreshed ? 0 : remaining / 4);
    BlobDeadline attempt(deadline.Capped(direct));
    first = disks_.Read(id_, slice.Source(primary), slice.offset, out, slice.length, request.probe, cooling,
                        request.slots.get());
    if (!first.ok()) request.Observe(slice.Source(primary), slice.offset, slice.length, first, cooling);
    if (first.ok()) {
      runtime_->metrics.Served(BlobMetrics::Direct);
      return {};
    }
    if (!alternatives) return first;
  }
  if (deadline.Expired()) return first;
  if (!BlobValidation::IsEc(type)) {
    for (unsigned left = std::popcount(alternatives); left; --left) {
      const auto i = disks_.Prefer(slice, alternatives);
      alternatives &= ~ReadSources::Bit(i);
      const auto remaining = deadline.Remaining();
      BlobDeadline attempt(deadline.Capped((remaining - remaining / 8) / left));
      auto s = disks_.Read(id_, slice.Source(i), slice.offset, out, slice.length, request.probe, cooling,
                           request.slots.get());
      if (s.ok()) {
        runtime_->metrics.Served(BlobMetrics::Alternate);
        return {};
      }
      request.Observe(slice.Source(i), slice.offset, slice.length, s, cooling);
      if (ReadSources::Stale(s.code) || ReadSources::IntegrityError(s.code)) first = std::move(s);
    }
    return first;
  }
  // A fanout of slow donors shares the caller's budget with a possible map refresh.
  const auto remaining = deadline.Remaining();
  BlobDeadline recovery(request.refreshed ? deadline : deadline.Capped(remaining - remaining / 4));
  auto recovered = Recover(request, slice, ec, local, eligible_slots & ~ReadSources::Bit(slice.slot), out, verified);
  if (recovered.code == KYTESTORE_UNAVAILABLE && !first.ok() && eligible(slice.slot)) return first;
  if (recovered.ok())
    runtime_->metrics.Served(slice.tail && local >= slice.tail->parity_prefix ? BlobMetrics::EcTail
                                                                              : BlobMetrics::EcFull);
  return recovered;
}

Status BlobIo::Recover(ReadAttempt& request, const ReadSlice& slice, EcLayout ec, uint64_t local, uint64_t eligible,
                       char* out, const VerifiedRead* verified) {
  const size_t k = ec.data_units, p = ec.parity_units, packet = ec.stripe_size_bytes / k;
  const auto* cut = slice.tail && local >= slice.tail->parity_prefix ? &*slice.tail : nullptr;
  uint64_t used = 0, window = 0;
  if (cut) {
    if (cut->protected_end <= cut->parity_prefix || cut->redo_end <= cut->redo_start || local > cut->protected_end ||
        slice.length > cut->protected_end - local)
      return request.InvalidMapping("invalid published UAW extent");
    used = cut->protected_end - cut->parity_prefix;
    window = cut->redo_end - cut->redo_start;
    if (used >= ec.stripe_size_bytes || window > 2 * packet + kyte::protocol::UawRedo::kBytes)
      return request.InvalidMapping("invalid published UAW window");
  }
  memory::InstanceBudget::Lease charge(runtime_->memory);
  const auto zero_bytes = cut ? (k - (used + packet - 1) / packet) * packet : 0;
  if (!charge.TryGrow(sizeof(BlobReadBatch) + (k + p) * 1280 + used + zero_bytes + 4096))
    return {KYTESTORE_OUT_OF_MEMORY, "EC read workspace reservation exhausted"};
  if (!request.TryLimitRpcs(std::min(disks_.RpcLimit(), BlobReadPlanner::kDefaults.parallelism)))
    return {KYTESTORE_OUT_OF_MEMORY, "EC donor window reservation exhausted"};
  auto batch = std::make_shared<BlobReadBatch>(runtime_, id_, slice, ec, cut != nullptr, request.probe,
                                               std::move(charge), request.slots);
  std::vector<std::string> pieces(k + p);
  std::vector<uint16_t> rows;
  rows.reserve(k + p);
  uint64_t donors = 0;
  std::array<const char*, ReadMapInfo::kMaxSlots> borrowed{};
  for (size_t row = 0; row < k + p; ++row) {
    if (!cut && verified && row != slice.slot && row < k &&
        (borrowed[row] = verified->Row(ec, row, slice.offset, slice.length))) {
      rows.push_back(row);
      continue;
    }
    if (cut && row < k && row * packet >= used) {
      pieces[row].resize(packet, 0);
      rows.push_back(row);
      continue;
    }
    const bool redo = cut && row >= k;
    const size_t slot = redo ? row + p : row;
    if (!(eligible & ReadSources::Bit(slot)) || !ReadSources::Formal(row, slice.slot, k + p, 0)) continue;
    donors |= ReadSources::Bit(slot);
  }
  while (donors) {
    const size_t slot = disks_.Prefer(slice, donors);
    donors &= ~ReadSources::Bit(slot);
    const bool redo = cut && slot >= k + p;
    const auto row = redo ? slot - p : slot;
    const auto at = redo ? cut->redo_start : cut ? cut->parity_prefix / k : slice.offset;
    const auto length = redo ? window : cut ? std::min<uint64_t>(packet, used - row * packet) : slice.length;
    batch->Add(slice, row, slot, at, length, redo);
  }
  if (rows.size() + batch->Size() < k) return {KYTESTORE_UNAVAILABLE, "insufficient eligible decoding sources"};
  const auto zero_rows = rows.size();
  size_t launched = 0, pending = 0;
  Status failure{KYTESTORE_UNAVAILABLE, "insufficient verified decoding sources"};
  const auto deadline = BlobDeadline::Current();
  bool digest_failed = false;
  while (!deadline.Expired()) {
    const size_t needed = rows.size() < k ? k - rows.size() : 1;
    const size_t limit = request.slots->Limit();
    while (launched < batch->Size() && pending < std::min(needed, limit)) {
      batch->Submit(launched++);
      ++pending;
    }
    if (!pending) break;
    BlobReadBatch::Reply reply;
    const bool spare = launched < batch->Size() && pending < limit;
    if (!batch->Next(reply, spare)) {
      if (spare && !deadline.Expired()) {
        batch->Submit(launched++);
        ++pending;
      }
      continue;
    }
    --pending;
    const auto& input = batch->Source(reply.index);
    if (!reply.status.ok()) {
      request.Observe(slice.Source(input.slot), input.offset, input.length, reply.status, reply.cooling);
      if (failure.code == KYTESTORE_UNAVAILABLE || ReadSources::Stale(reply.status.code) ||
          ReadSources::IntegrityError(reply.status.code))
        failure = std::move(reply.status);
      continue;
    }
    rows.push_back(input.row);
    pieces[input.row] = std::move(reply.bytes);
    if (rows.size() < k) continue;
    if (!cut) break;
    std::string restored;
    auto s = kyte::protocol::UawTail::RestoreWithNewest(*cut, ec, pieces, rows, zero_rows, deadline, restored);
    if (s.ok()) {
      batch->Finish();
      std::memcpy(out, restored.data() + (local - cut->parity_prefix), slice.length);
      return {};
    }
    if (s.code != KYTESTORE_CRC_FAILED) {
      if (digest_failed && s.code == KYTESTORE_DEADLINE_EXCEEDED && !s.cause_code) s.cause_code = KYTESTORE_CRC_FAILED;
      batch->Finish();
      return {s.code, std::move(s.message), s.cause_code};
    }
    runtime_->metrics.DigestMismatch();
    digest_failed = true;
  }
  batch->Finish();
  if (cut || rows.size() < k) {
    if (digest_failed) failure = {KYTESTORE_CRC_FAILED, "no UAW source combination matched the adopted digest"};
    return deadline.Expired() ? Status{KYTESTORE_DEADLINE_EXCEEDED, {}, failure.code} : failure;
  }
  {
    kyte::protocol::RsDecoder codec;
    if (!codec.Prepare(k, p, rows, slice.slot)) return request.InvalidMapping("invalid decoding rows");
    std::memset(out, 0, slice.length);
    for (size_t i = 0; i < rows.size(); ++i) {
      const auto row = rows[i];
      const auto* input = borrowed[row] ? borrowed[row] : pieces[row].data();
      codec.Accumulate(i, reinterpret_cast<const uint8_t*>(input), reinterpret_cast<uint8_t*>(out), slice.length);
    }
  }
  return {};
}
}  // namespace kytestore::blob
#endif
