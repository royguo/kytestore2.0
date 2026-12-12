#include <rocksdb/write_batch.h>

#include "bucket/store.h"

namespace kytestore::cache {
// The configured local limit is independent of remote namespace and bucket usage queries.
Status BucketStore::Retire(engine::WriteBatch& batch, std::string_view key, Policy old, Policy next, Admission& budget,
                           uint64_t now) {
  const auto physical = BucketKey::Encode(key, old.deadline);
  // Expiry needs only the policy and the encoded key. The compaction filter may already have
  // discarded the payload. Defer exact accounting until a live LRU victim would be necessary.
  if ((old.deadline && old.deadline <= now) || (next.rank && budget.bytes <= capacity_ / 2)) {
    budget.upper_bound = true;
  } else {
    engine::PinnableSlice value;
    auto read = db_->Get({}, handles_[kData], physical, &value);
    if (read.IsNotFound()) return {KYTESTORE_CORRUPTION, "live policy row has no data"};
    if (!read.ok()) return EngineStatus(read);
    const auto bytes = uint64_t{1} + key.size() + value.size();
    if (bytes > budget.bytes) return {KYTESTORE_CORRUPTION, "inconsistent local admission budget"};
    budget.bytes -= bytes;
  }
  if (!next.rank || old.deadline != next.deadline) {
    auto d = batch.Delete(handles_[kData], physical);
    if (!d.ok()) return EngineStatus(d);
  }
  return StagePolicy(batch, key, old, next);
}

// A restored bucket or a TTL compaction may leave only an upper bound. Reconcile before evicting live keys.
// At this point the batch already removes all expired entries and the key being replaced.
Status BucketStore::Reconcile(std::optional<std::string_view> replacing, uint64_t now, Admission& budget) const {
  engine::ReadOptions opts;
  opts.fill_cache = false;
  opts.allow_unprepared_value = true;
  std::unique_ptr<engine::Iterator> it(db_->NewIterator(opts, handles_[kData]));
  const auto skip = replacing ? BucketKey::SeekKey(*replacing) : std::string{};
  budget = {};
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    auto encoded = it->key().ToStringView();
    uint32_t length;
    uint64_t deadline;
    if (!BucketKey::Parse(encoded, length, deadline)) return {KYTESTORE_CORRUPTION, "invalid data key"};
    if ((deadline && deadline <= now) || (replacing && encoded.starts_with(skip))) continue;
    if (!it->PrepareValue()) return EngineStatus(it->status());
    const auto bytes = uint64_t{1} + length + it->value().size();
    if (bytes > capacity_ - budget.bytes) return {KYTESTORE_CORRUPTION, "local bucket exceeds capacity"};
    budget.bytes += bytes;
  }
  return EngineStatus(it->status());
}

}  // namespace kytestore::cache
