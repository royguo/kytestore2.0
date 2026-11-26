#include "blob_io.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include "kyte/meta/blob_validation.h"
#include "kytestore/log.h"

namespace kytestore::blob {
using namespace kyte::meta;

Status BlobIo::WriterSlice(uint64_t at, uint64_t length, ReadSlice& slice, bool fetch) {
  const ChunkPlan* plan = nullptr;
  uint64_t mapped = 0;
  const UawProgress* tail_proof = nullptr;
  auto find = [&](const ChunkPlan& p, uint64_t n, const std::optional<UawProgress>& proof, uint64_t mask) {
    if (at >= p.blob_start && at - p.blob_start < n) {
      plan = &p;
      mapped = n;
      tail_proof = proof ? &*proof : nullptr;
      slice.eligible_slots = mask;
    }
  };
  if (progress_.tail) {
    const auto& tail = view_.state.open_tail;
    const auto mask = tail && tail->plan.key == plan_.key ? tail->eligible_slots : UINT64_MAX;
    find(plan_, progress_.tail->confirmed_length, progress_.tail->uaw, mask);
  }
  if (!plan) {
    for (const auto& c : view_.chunks) {
      find(c.plan, c.mapped_length, c.uaw, c.eligible_slots);
      if (plan) break;
    }
    if (!plan) {
      if (!fetch) return {KYTESTORE_NOT_FOUND, {}};
      ReadView page;
      BlobDirectory::Lease page_charge(runtime_->memory);
      auto s = dir_.RequestRetained(page_charge, Op::GetChunks, id_, page, id_,
                                    ChunkRange{at, length, view_.state.map_version});
      if (!s.ok()) return s;
      if (page.state.map_version != view_.state.map_version || page.chunks.empty())
        return {KYTESTORE_CONFLICT, "writer read mapping changed"};
      view_.chunks = std::move(page.chunks);
      history_charge_ = std::move(page_charge);
      const auto& c = view_.chunks.front();
      find(c.plan, c.mapped_length, c.uaw, c.eligible_slots);
      if (!plan) return {KYTESTORE_CORRUPTION, "missing readable extent"};
    }
  }
  // Activate validates the entire bound plan before publishing it to this handle.
  // Historical plans can arrive in a separate GetChunks reply.
  if (plan != &plan_) {
    auto s = BlobValidation::ValidatePlan(*plan, view_.state);
    if (!s.ok()) return s;
  }
  const auto local = at - plan->blob_start;
  slice.plan = plan;
  slice.group_start = plan->blob_start;
  slice.group_end = plan->blob_start + mapped;
  slice.group_id = plan->key.chunk_id;
  slice.slot = slice.Position(plan->ec, local, std::min(length, mapped - local));
  if (tail_proof && tail_proof->protected_length > tail_proof->parity_prefix && !tail_proof->units.empty())
    slice.tail = ReadTail::From(0, *plan, *tail_proof);
  const auto& slot = plan->replicas[slice.slot];
  slice.chunk_id = slot.unit_chunk_id;
  slice.target = &slot.target;
  slice.endpoint = &slot.endpoint;
  return {};
}
std::pair<uint64_t, uint64_t> BlobIo::ReadableRange() const noexcept {
  const uint64_t first = read_map_ ? read_map_->map.info.first : 0;
  if (writer_) return {std::max(view_.state.first_valid_offset, first), acknowledged_};
  return {first, read_map_->map.info.eof};
}

// Try the cached route and its replica or EC alternatives within one admission deadline. EOF discovery and
// exhaustion of stale sources share a single map refresh. Only a successful read publishes a byte count.
Status BlobIo::Read(uint64_t offset, char* data, size_t length, size_t& read, bool speculative) {
  if (closed_) return {KYTESTORE_CLOSED, {}};
  read = 0;
  ReadAttempt attempt(runtime_->memory);
  // A failed speculative batch leaves each original call its own refresh allowance.
  attempt.refreshed = speculative;
  Status s;
  // Public admission has checked the exclusive end for overflow. A discarded prefix stays out of range.
  if (!speculative && !writer_ && offset + length > read_map_->map.info.eof && offset >= read_map_->map.info.first) {
    attempt.refreshed = true;
    s = runtime_->read_maps.Refresh(id_, BlobMetrics::EndOfFile, read_map_);
  }
  if (s.ok()) s = ReadMapped(attempt, offset, data, length, read);
  if (attempt.refresh_reason && kyte::protocol::ReadSources::SourceFailure(s.code) && !attempt.refreshed &&
      !BlobDeadline::Current().Expired()) {
    const auto reason = *attempt.refresh_reason;
    const auto previous = read_map_ ? read_map_->map.info : ReadMapInfo{};
    attempt.refreshed = true;
    auto refresh = runtime_->read_maps.Refresh(id_, reason, read_map_);
    if (!refresh.ok()) {
      s.cause_code = refresh.code;
    } else if (reason == BlobMetrics::StaleSource || !previous.map_version ||
               previous.map_version != read_map_->map.info.map_version || previous.eof != read_map_->map.info.eof) {
      // A writer still owns its local active tail. Identical exhausted routes cannot add a source.
      auto retried = ReadMapped(attempt, offset, data, length, read);
      if (retried.code == KYTESTORE_UNAVAILABLE && !retried.cause_code) retried.cause_code = s.code;
      s = std::move(retried);
    }
  }
  if (!s.ok() && !speculative) {
    runtime_->metrics.Failed();
    if (!attempt.faults.empty()) {
      const auto& last = attempt.faults.back();
      LOG_EVERY_N_SECONDS(
          WARNING, 10, (logging::Fields{last.uid, last.disk.node_id, last.disk.disk_id}),
          "blob read failed namespace=%llu blob=%llu chunk=%llu offset=%llu length=%zu code=%s cause=%s",
          (unsigned long long)id_.high, (unsigned long long)id_.low, (unsigned long long)last.chunk,
          (unsigned long long)offset, length, kytestore_status_label(s.code), kytestore_status_label(s.cause_code));
    }
  }
  return s;
}
Status BlobIo::ReadMapped(ReadAttempt& attempt, uint64_t offset, char* data, size_t length, size_t& read) {
  const auto [first, visible] = ReadableRange();
  if (offset < first || offset > visible) return {KYTESTORE_OUT_OF_RANGE, "read offset outside published Blob range"};
  const size_t wanted = std::min<uint64_t>(length, visible - offset);
  size_t done = 0;
  while (done < wanted) {
    const auto at = offset + done;
    const auto left = wanted - done;
    ReadSlice first_slice;
    auto status = LocateSlice(at, left, first_slice, true);
    if (!status.ok()) {
      if (status.code == KYTESTORE_CONFLICT) attempt.refresh_reason = BlobMetrics::StaleSource;
      return status;
    }
    const auto first_length = std::min<uint64_t>(left, first_slice.group_end - at);
    if (first_length == left) {
      auto result = ReadRange(attempt, at, data + done, left, first_slice);
      if (!result.ok()) return result;
      done += left;
      break;
    }
    std::array<ReadSlice, BlobExecutor::kGroupsPerRead> slices;
    std::array<size_t, BlobExecutor::kGroupsPerRead + 1> boundaries{};
    slices[0] = first_slice;
    boundaries[1] = first_length;
    size_t groups = 1;
    // A writer may fetch a missing historical mapping only after every worker
    // borrowing the previous page has joined. Known groups are immutable here.
    while (groups < slices.size() && boundaries[groups] < left) {
      const auto pos = at + boundaries[groups];
      auto& next = slices[groups];
      status = LocateSlice(pos, left - boundaries[groups], next, false);
      if (status.code == KYTESTORE_NOT_FOUND) break;
      if (!status.ok()) return status;
      boundaries[++groups] = std::min<uint64_t>(left, next.group_end - at);
    }
    if (groups == 1) {
      status = ReadRange(attempt, at, data + done, first_length, first_slice);
      if (!status.ok()) return status;
      done += first_length;
      continue;
    }
    std::array<ReadAttempt, BlobExecutor::kGroupsPerRead> attempts;
    for (size_t i = 0; i < groups; ++i) attempts[i].Fork(attempt);
    runtime_->metrics.ReadGroups(groups);
    status = BlobExecutor::Parallel(runtime_, groups, [&](size_t i) {
      return ReadRange(attempts[i], at + boundaries[i], data + done + boundaries[i], boundaries[i + 1] - boundaries[i],
                       slices[i]);
    });
    for (size_t i = 0; i < groups; ++i) attempt.Merge(attempts[i]);
    if (!status.ok()) return status;
    done += boundaries[groups];
  }
  read = done;
  return {};
}

Status BlobIo::LocateSlice(uint64_t at, size_t length, ReadSlice& slice, bool fetch) {
  if (writer_ && (at >= plan_.blob_start || !read_map_ || at >= read_map_->map.info.eof)) {
    auto status = WriterSlice(at, length, slice, fetch);
    if (!status.ok()) return status;
  } else {
    slice = read_map_->map.Locate(at, length);
  }
  if (!slice.length || slice.group_end <= at) return {KYTESTORE_CORRUPTION, "invalid Blob group boundary"};
  return {};
}

Status BlobIo::ReadRange(ReadAttempt& attempt, uint64_t offset, char* data, size_t wanted, ReadSlice slice) {
  size_t done = 0;
  while (done < wanted) {
    if (BlobDeadline::Current().Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "expired during blob read"};
    if (done) {
      slice = {};
      auto s = LocateSlice(offset + done, wanted - done, slice, false);
      if (!s.ok()) return s;
    }
    slice.length = std::min<uint64_t>(slice.length, KYTESTORE_IO_HARD_LIMIT);
    const auto type = writer_ ? view_.state.replica_type : read_map_->map.info.replica_type;
    const auto geometry = writer_ ? view_.state.ec : read_map_->map.info.ec;
    const size_t slots = slice.plan ? slice.plan->replicas.size() : read_map_->map.info.Slots();
    const auto local = offset + done - slice.group_start;
    attempt.skipped = false;
    attempt.refresh_reason = BlobMetrics::SourcesExhausted;
    auto status = ReadSliceData(attempt, slice, type, geometry, slots, local, data + done);
    if (!status.ok() && attempt.skipped && !BlobDeadline::Current().Expired()) {
      // An advisory cooldown must not mask the last surviving readable quorum.
      attempt.probe = true;
      status = ReadSliceData(attempt, slice, type, geometry, slots, local, data + done);
      attempt.probe = false;
    }
    if (!status.ok()) return status;
    attempt.refresh_reason.reset();
    done += slice.length;
  }
  return {};
}
}  // namespace kytestore::blob
#endif
