#include <rocksdb/write_batch.h>

#include <algorithm>

#include "bucket/encoding.h"
#include "bucket/store.h"

namespace kytestore::kitecache {
// Prefixes are disjoint even for empty or arbitrary binary keys. L sorts last for tail recovery.
static constexpr std::string_view kByKey = "K/";
static constexpr std::string_view kByRank = "L/";
static constexpr std::string_view kByExpiry = "E/";

static std::string Ordered(std::string_view prefix, uint64_t n) {
  std::string result(prefix);
  encoding::Append(result, n, 8);
  return result;
}

Status BucketStore::Lookup(std::string_view key, Policy& p) const {
  p = {};
  engine::PinnableSlice record;
  auto s = db_->Get({}, handles_[kPolicy], std::string(kByKey).append(key), &record);
  if (s.IsNotFound()) return {};
  if (!s.ok()) return EngineStatus(s);
  const auto bytes = record.ToStringView();
  if (bytes.size() != 12 && bytes.size() != 20) return {KYTESTORE_CORRUPTION, "invalid key-to-rank record"};
  p.rank = encoding::Read(bytes.substr(0, 8));
  p.bytes = static_cast<uint32_t>(encoding::Read(bytes.substr(8, 4)));
  if (bytes.size() == 20) p.deadline = encoding::Read(bytes.substr(12));
  if (!p.rank || p.bytes < key.size() || (bytes.size() == 20 && !p.deadline))
    return {KYTESTORE_CORRUPTION, "invalid rank, size or expiry"};
  return {};
}

Status BucketStore::RecoverPolicy() {
  // Recovery has exclusive access until both families are ready for native compaction.
  std::unique_ptr<engine::Iterator> it(db_->NewIterator({}, handles_[kPolicy]));
  it->SeekToLast();
  if (!it->Valid()) {
    if (!it->status().ok()) return EngineStatus(it->status());
    it.reset(db_->NewIterator({}, handles_[kData]));
    it->SeekToFirst();
    if (it->Valid()) return {KYTESTORE_CORRUPTION, "cache data without policy"};
    return EngineStatus(it->status());
  }
  auto tail = it->key().ToStringView();
  if (!tail.starts_with(kByRank) || tail.size() != kByRank.size() + 8)
    return {KYTESTORE_CORRUPTION, "invalid last cache rank"};
  latest_ = encoding::Read(tail.substr(kByRank.size()));
  Policy entry;
  auto s = Lookup(it->value().ToStringView(), entry);
  if (!s.ok()) return s;
  if (!latest_ || entry.rank != latest_) return {KYTESTORE_CORRUPTION, "cache rank has no matching key"};
  return RecoverCharge(entry.bytes);
}

Status BucketStore::UserWrittenBytes(uint64_t& bytes) const {
  // The worker can lag the clock. Only inspect the expired prefix, without loading user values
  // or promoting keys. Charge reclamation itself stays part of the next atomic write.
  const auto now = clock_();
  auto visible = charged_;
  std::unique_ptr<engine::Iterator> it(db_->NewIterator({}, handles_[kPolicy]));
  for (it->Seek(kByExpiry); it->Valid(); it->Next()) {
    auto row = it->key().ToStringView();
    if (!row.starts_with(kByExpiry)) break;
    row.remove_prefix(kByExpiry.size());
    if (row.size() < 8) return {KYTESTORE_CORRUPTION, "malformed expiry key"};
    auto deadline = encoding::Read(row.substr(0, 8));
    if (deadline > now) break;
    Policy old;
    auto s = Lookup(row.substr(8), old);
    if (!s.ok()) return s;
    if (!old.rank || !deadline || old.deadline != deadline || old.bytes > visible)
      return {KYTESTORE_CORRUPTION, "inconsistent expired cache entry"};
    visible -= old.bytes;
  }
  if (!it->status().ok()) return EngineStatus(it->status());
  bytes = visible;
  return {};
}

Status BucketStore::StagePolicy(engine::WriteBatch& batch, std::string_view key, Policy old, Policy next) {
  auto* cf = handles_[kPolicy];
  engine::Status s;
  if (old.rank) s = batch.Delete(cf, Ordered(kByRank, old.rank));
  if (s.ok() && old.deadline != next.deadline) {
    if (old.deadline) s = batch.Delete(cf, Ordered(kByExpiry, old.deadline).append(key));
    if (s.ok() && next.deadline) s = batch.Put(cf, Ordered(kByExpiry, next.deadline).append(key), "");
  }
  if (!s.ok()) return EngineStatus(s);
  auto lookup = std::string(kByKey).append(key);
  if (!next.rank) return EngineStatus(batch.Delete(cf, lookup));
  std::string record;
  encoding::Append(record, next.rank, 8);
  encoding::Append(record, next.bytes, 4);
  if (next.deadline) encoding::Append(record, next.deadline, 8);
  s = batch.Put(cf, lookup, record);
  if (s.ok()) s = batch.Put(cf, Ordered(kByRank, next.rank), key);
  return EngineStatus(s);
}

Status BucketStore::Promote(std::string_view key, Policy old) {
  if (old.rank == latest_) return {};
  if (latest_ == UINT64_MAX) return {KYTESTORE_NO_SPACE, "bucket access sequence exhausted"};
  engine::WriteBatch batch;
  auto s = StagePolicy(batch, key, old, {latest_ + 1, old.deadline, old.bytes});
  if (s.ok()) s = Commit(batch, false);
  if (s.ok()) ++latest_;
  return s;
}

Status BucketStore::Evict(engine::WriteBatch& batch, const ReclaimGoal& goal, uint64_t now, uint64_t& budget,
                          Reclaimed& removed) {
  // Plan and commit under the same bucket mutex. A periodic pass always visits expiry, even when
  // there is no space pressure. A waiting Put can stop as soon as its entire value fits.
  engine::ReadOptions read;
  // The expiry and rank heads are revisited even on idle buckets. Keep their remote blocks in the shared cache.
  std::unique_ptr<engine::Iterator> it(db_->NewIterator(read, handles_[kPolicy]));
  for (const auto prefix : {kByExpiry, kByRank}) {
    const bool expiry = prefix == kByExpiry;
    if (!expiry && budget <= goal.trigger) return {};
    for (it->Seek(prefix); it->Valid(); it->Next()) {
      const auto row = it->key().ToStringView();
      if (!row.starts_with(prefix)) break;
      if (row.size() < prefix.size() + 8 || (!expiry && row.size() != prefix.size() + 8))
        return {KYTESTORE_CORRUPTION, "malformed eviction index"};
      const auto number = encoding::Read(row.substr(prefix.size(), 8));
      if (!number) return {KYTESTORE_CORRUPTION, "zero policy rank or deadline"};
      if (expiry && number > now) break;
      const auto key = expiry ? row.substr(prefix.size() + 8) : it->value().ToStringView();
      if (goal.replacing && key == *goal.replacing) continue;
      Policy victim;
      auto s = Lookup(key, victim);
      if (!s.ok()) return s;
      if (!victim.rank || number != (expiry ? victim.deadline : victim.rank))
        return {KYTESTORE_CORRUPTION, "eviction index differs from lookup record"};
      // The rank iterator still sees expired rows staged in the same WriteBatch.
      if (!expiry && victim.deadline && victim.deadline <= now) continue;
      s = Retire(batch, key, victim, {}, budget);
      if (!s.ok()) return s;
      if (expiry)
        ++removed.expired;
      else
        ++removed.lru;
      if (removed.Count() == goal.max_keys || ((!expiry || goal.replacing) && budget <= goal.target)) return {};
    }
    if (!it->status().ok()) return EngineStatus(it->status());
  }
  return {KYTESTORE_CORRUPTION, "incomplete eviction index"};
}

Status BucketStore::Sweep(const EvictionOptions& options, Reclaimed& removed) {
  removed = {};
  // Round high up and low down without overflowing a 64-bit capacity.
  const auto percent = [&](uint32_t p, uint32_t bias) {
    return capacity_ / 100 * p + (capacity_ % 100 * p + bias) / 100;
  };
  const auto target = percent(options.low_watermark_percent, 0);
  const auto trigger = trimming_ || !capacity_ ? target : percent(options.high_watermark_percent, 99) - 1;
  auto budget = charged_;
  engine::WriteBatch batch;
  Reclaimed victims;
  auto s = Evict(batch, {std::nullopt, trigger, target, options.keys_per_batch}, clock_(), budget, victims);
  if (!s.ok()) return s;
  if (victims.Count()) {
    s = Commit(batch, true, budget);
    if (!s.ok()) return s;
    deleted_ = true;
  }
  trimming_ = (trimming_ || victims.lru) && budget > target;
  removed = victims;
  return {};
}
}  // namespace kytestore::kitecache
