#include "blob_io.h"

#ifdef KYTE_BLOB_DATA_CLIENT
#include "kyte/meta/blob_validation.h"

namespace kytestore::blob {
using namespace kyte::meta;

// Keep a budgeted map for private reads and flushes. The next refill only needs receipts from this window.
Status BlobIo::ArchivePrivate() {
  if (!progress_.tail) return {};
  auto& current = *progress_.tail;
  if (!current.confirmed_length) return {KYTESTORE_CONFLICT, "cannot skip an empty private group"};
  const auto slots = plan_.replicas.size();
  const auto charge = 1024 + slots * 1536;
  BlobDirectory::Lease reservation(runtime_->memory);
  if (!reservation.TryGrow(charge)) return {KYTESTORE_OUT_OF_MEMORY, "private writer map budget exhausted"};
  SealedChunk group;
  group.plan = plan_;
  group.mapped_length = group.seal_length = current.confirmed_length;
  group.uaw = current.uaw;
  auto& receipts = progress_.unpublished->completed;
  if (receipts.size() == receipts.capacity()) receipts.reserve(grant_.groups.size());
  private_history_.push_back({std::move(group), std::move(reservation)});
  receipts.push_back(std::move(current));
  progress_.tail.reset();
  plan_ = {};
  active_.clear();
  return {};
}

Status BlobIo::RefillPrivate() {
  GroupGrant grant;
  const bool resolving = prepare_id_.high || prepare_id_.low;
  auto s = dir_.DecodeRequest(prepare_id_, Op::RefillGroups, id_, &grant_charge_, grant, progress_, last_grant_);
  if (!s.ok()) {
    if (!resolving && s.code != KYTESTORE_OUTCOME_UNKNOWN) prepare_id_ = {};
    return s;
  }
  if (grant.groups.empty() || grant.groups.size() > GroupGrant::kMaxWindow)
    return {KYTESTORE_PROTOCOL_ERROR, "invalid private refill"};
  last_grant_ = grant.groups.back().plan.key;
  grant_ = std::move(grant);
  next_grant_ = 0;
  progress_.unpublished.emplace();
  prepare_id_ = {};
  return {};
}

Status BlobIo::ReplacePrivate() {
  auto& candidate = grant_.groups.at(next_grant_);
  PreparedChunkGroup replacement;
  const bool resolving = replacement_id_.high || replacement_id_.low;
  auto s = dir_.RequestWithId(replacement_id_, Op::PrepareChunkGroup, id_, replacement,
                              PrepareChunkGroupRequest{progress_.position, candidate.predecessor, candidate.plan.key,
                                                       failed_create_slots_, true});
  if (!s.ok()) {
    if (!resolving && s.code != KYTESTORE_OUTCOME_UNKNOWN) replacement_id_ = {};
    return s;
  }
  if (replacement.plan.key.chunk_id == candidate.plan.key.chunk_id ||
      replacement.plan.writer_epoch != progress_.position.owner.epoch || !replacement.creation_tag)
    return {KYTESTORE_PROTOCOL_ERROR, "replacement is not a fresh private placement"};
  candidate = std::move(replacement);
  if (next_grant_ + 1 == grant_.groups.size())
    last_grant_ = candidate.plan.key;
  else
    grant_.groups[next_grant_ + 1].predecessor = candidate.plan.key;
  progress_.unpublished->started = next_grant_;
  failed_create_slots_ = 0;
  replace_candidate_.reset();
  replacement_id_ = {};
  return {};
}

Status BlobIo::RotatePrivate() {
  auto s = ArchivePrivate();
  if (!s.ok()) return s;
  if (next_grant_ == grant_.groups.size()) {
    s = RefillPrivate();
    if (!s.ok()) return s;
  }
  if (failed_create_slots_ || replacement_id_.high || replacement_id_.low) {
    s = ReplacePrivate();
    if (!s.ok()) return s;
  }
  auto candidate = grant_.groups[next_grant_];
  candidate.plan.blob_start = end_;
  candidate.plan.capacity_bytes = std::min(candidate.plan.capacity_bytes, view_.state.CapacityEnd() - end_);
  s = Install(std::move(candidate));
  if (s.ok()) ++next_grant_;
  return s;
}

Status BlobIo::FlushPrivate(const ChunkPlan& plan, uint64_t length, const std::optional<UawProgress>& proof) {
  return BlobExecutor::Parallel(runtime_, plan.replicas.size(), [&](size_t i) -> Status {
    const auto& unit = plan.replicas[i];
    std::shared_ptr<ChunkSdk> disk;
    auto s = disks_.Get(unit.target, unit.endpoint, id_, disk);
    if (!s.ok()) return s;
    const auto end = proof ? proof->units[i].valid_end : BlobValidation::FormalEnd(plan, length);
    return disk->SyncChunk(unit.unit_chunk_id, unit.unique_id, end);
  });
}

Status BlobIo::SyncPrivate(uint64_t& synced) {
  if (replacement_id_.high || replacement_id_.low) {
    auto s = ReplacePrivate();
    if (!s.ok()) return s;
  }
  if (prepare_id_.high || prepare_id_.low) {
    auto s = RefillPrivate();
    if (!s.ok()) return s;
  }
  const bool data = end_ > progress_.position.sealed_prefix_end;
  if (!sync_id_.high && !sync_id_.low) {
    for (const auto& extent : private_history_) {
      const auto& group = extent.group;
      auto s = FlushPrivate(group.plan, group.mapped_length, group.uaw);
      if (!s.ok()) return s;
    }
    if (progress_.tail && progress_.tail->confirmed_length) {
      auto s = FlushPrivate(plan_, progress_.tail->confirmed_length, progress_.tail->uaw);
      if (!s.ok()) return s;
    }
  }
  const auto slots = BlobValidation::Slots(view_.state.replica_type, view_.state.ec, view_.state.replica_count);
  DurableEnd result;
  auto s = dir_.Sync(progress_, end_, data ? kyte::protocol::ReadSources::Mask(slots) : 0, sync_id_, result);
  if (!s.ok()) return s;
  if (result.synced_end != end_ || result.map_version < progress_.position.map_version)
    return {KYTESTORE_OUTCOME_UNKNOWN, "invalid private Sync decision", KYTESTORE_PROTOCOL_ERROR};
  view_.state.map_version = progress_.position.map_version = result.map_version;
  view_.state.sealed_prefix_end = progress_.position.sealed_prefix_end = synced = end_;
  view_.state.synced_end = end_;
  const auto consumed = progress_.unpublished->started;
  progress_.tail.reset();
  progress_.unpublished.emplace();
  plan_ = {};
  active_.clear();
  std::vector<PrivateExtent>().swap(private_history_);
  grant_.groups.erase(grant_.groups.begin(), grant_.groups.begin() + consumed);
  failed_create_slots_ = 0;
  replace_candidate_.reset();
  if (grant_.groups.empty()) last_grant_.reset();
  next_grant_ = 0;
  sync_id_ = {};
  certified_here_ = true;
  return {};
}
}  // namespace kytestore::blob
#endif
