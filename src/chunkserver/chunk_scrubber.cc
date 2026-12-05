#include "chunkserver/chunk_scrubber.h"

#include "common/log.h"
#include "protocol/chunk_format.h"
#include "service/maintenance_types.h"

namespace kyte::v2::local {
bool ChunkScrubber::Current(const KVRecord& r, ChunkState& live) const {
  return !store_.IsFenced() && directory_.Get(r.id, live).ok() && live.unique_id == r.state.unique_id &&
         live.chunk_journal_sn == r.state.chunk_journal_sn && live.status == r.state.status &&
         !live.NeedsWriteRecovery() && !store_.fenced_.contains(r.id) && !store_.HasMutation(r.id) &&
         !store_.deleting_.contains(r.id) && !store_.trimming_.contains(r.id) && !store_.sealing_.contains(r.id) &&
         store_.repair_target_ != r.id;
}
Result ChunkScrubber::RepairNext(bool& attempted) {
  if (!repairer_ || !directory_.HasBrokenChunks() || store_.repair_target_) return {};
  const auto now = kytestore::SystemUtil::MonotonicMicros();
  if (last_repair_pass_ && now - last_repair_pass_ < store_.repair_options_.retry_interval_us) return {};
  if (!repair_limit_) repair_limit_ = directory_.SnapshotLimit();
  const size_t end = std::min(repair_limit_, repair_cursor_ + ChunkRepairOptions::kDirectorySlotsPerTick);
  auto r = directory_.NextScrubCandidate(repair_cursor_, end, true);
  if (repair_cursor_ == repair_limit_) {
    repair_cursor_ = repair_limit_ = 0;
    last_repair_pass_ = now;
  }
  if (!r) return {};
  // Boot already retried the device. Give the five-second local recheck a turn,
  // then allow authoritative replacement even when that object remains unreadable.
  if (r->state.recheck_pending && now - started_us_ < 2 * MaintenanceSchedule::kRetryUs) return {};
  attempted = true;
  ++stats_.repair_attempts;
  auto result = repairer_->RepairInBackground(*r);
  if (result.ok())
    ++stats_.repair_completed;
  else {
    ++stats_.repair_failures;
    LOG_EVERY_N_SECONDS(WARNING, 5, kytestore::logging::Fields{r->state.unique_id},
                        "scrub_repair_deferred chunk=%llu code=%s detail=%s", (unsigned long long)r->id,
                        kytestore::client::CodeName(result.code), result.message.c_str());
  }
  return result;
}
Result ChunkScrubber::Tick() {
  if (!store_.repair_options_.scrub_interval_us || store_.IsFenced()) return {};
  bool attempted = false;
  auto result = RepairNext(attempted);
  if (attempted) return result;
  if (!scanning_) {
    if (cursor_ == limit_) {
      if (limit_) ++stats_.passes;
      cursor_ = 0;
      limit_ = directory_.SnapshotLimit();
    }
    const size_t end = std::min(limit_, cursor_ + ChunkRepairOptions::kDirectorySlotsPerTick);
    scanning_ = directory_.NextScrubCandidate(cursor_, end, false);
    if (!scanning_) return {};
    page_ = last_sn_ = 0;
    checked_header_ = false;
  }
  // Keep a value across yielding IO, never a directory iterator.
  const auto record = *scanning_;
  return Inspect(record);
}
Result ChunkScrubber::Inspect(const KVRecord& r) {
  const auto& state = r.state;
  ChunkState live;
  if (!Current(r, live)) {
    scanning_.reset();
    return {};
  }
  const auto total = ChunkFormat::DataPages(state.length);
  auto& fs = store_.fs_;
  Result result;
  if (!checked_header_) {
    const bool sealed = state.status == ChunkStatus::Sealed;
    if (!store_.bandwidth_.TryAcquire(RepairTraffic::Scrub, (sealed ? 2 : 1) * kPageBytes)) {
      ++stats_.deferred;
      return {};
    }
    ChunkState identity = state;
    // Inspect just the identity/geometry of an open chunk. The startup EOF scan
    // can be unbounded and must never run on a maintenance tick.
    RecoveryStats reads;
    bool retryable = false;
    {
      LocalChunkStore::ReadPin pin(store_, state.Object(r.id));
      result = fs.InspectChunk(r.id, identity, reads, retryable, ChunkInspection::Scrub);
      if (pin.readers.overlapped || !Current(r, live)) {
        scanning_.reset();
        return {};
      }
    }
    if (result.ok() && identity.status != state.status) {
      ++stats_.defects;
      scanning_.reset();
      return store_.Fence(r.id, live, {Code::kCorruption, "scrub found invalid chunk header, mapping or footer"},
                          identity.status.Summary(), UINT64_MAX, UINT64_MAX,
                          identity.damage ? identity.damage->reasons : UnknownRange);
    }
    if (result.ok()) {
      checked_header_ = true;
      ++stats_.inspected;
      if (!total) scanning_.reset();
      return {};
    }
  } else {
    const size_t count =
        std::min<uint64_t>({total - page_, store_.repair_options_.scrub_pages, fs.BoundedBatchPages()});
    if (!store_.bandwidth_.TryAcquire(RepairTraffic::Scrub, count * kPageBytes)) {
      ++stats_.deferred;
      return {};
    }
    PageBuffer pages;
    {
      LocalChunkStore::ReadPin pin(store_, state.Object(r.id));
      result = fs.AcquirePages(count, pages);
      if (result.ok()) result = fs.ReadPages(state.Object(r.id), page_, pages.pages().first(count));
      if (pin.readers.overlapped || !Current(r, live)) {
        scanning_.reset();
        return {};
      }
    }
    if (result.ok()) {
      stats_.pages += count;
      for (const auto& page : pages.pages().first(count)) {
        const size_t used = std::min<uint64_t>(kPayloadBytes, state.length - page_ * kPayloadBytes);
        // A concurrently extended partial tail belongs to the next sweep.
        if (used < kPayloadBytes && live.length != state.length) {
          scanning_.reset();
          return {};
        }
        if (state.status == ChunkStatus::Sealed && page_ + 1 < total && ChunkFormat::ZeroPage(page)) {
          ++stats_.discarded;
          ++page_;
          continue;
        }
        result = ChunkFormat::ValidateLogicalPage(page, r.id, state, page_, used);
        if (!result.ok()) break;
        const auto sn = ChunkFormat::WriteSeqSn(page);
        if (sn < last_sn_) {
          ++stats_.defects;
          scanning_.reset();
          return store_.Fence(
              r.id, live,
              {Code::kInvalidPage, "scrub found decreasing write sequence at page=" + std::to_string(page_)},
              ChunkStatus::BrokenReadOnly, page_ * kPayloadBytes);
        }
        last_sn_ = sn;
        ++page_;
      }
      if (result.ok()) {
        if (page_ == total) scanning_.reset();
        return {};
      }
    }
  }
  scanning_.reset();
  if (LocalChunkStore::ProvenDamage(result) || fs.DeviceFailure(result.code)) {
    ++stats_.defects;
    LOG(WARNING, kytestore::logging::Fields{state.unique_id},
        "scrub_fault chunk=%llu uid=%llu page=%llu code=%s detail=%s", (unsigned long long)r.id,
        (unsigned long long)state.unique_id, (unsigned long long)page_, kytestore::client::CodeName(result.code),
        result.message.c_str());
    const bool page_failure = result.code == Code::kCrcFailed || result.code == Code::kInvalidPage;
    return store_.ClassifyFailure(r.id, live, std::move(result), page_failure ? page_ : UINT64_MAX);
  }
  return result;
}
}  // namespace kyte::v2::local
