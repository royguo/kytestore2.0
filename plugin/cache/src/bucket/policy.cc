#include <rocksdb/write_batch.h>

#include <algorithm>

#include "bucket/encoding.h"
#include "bucket/store.h"

namespace kytestore::cache {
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
  if (bytes.size() != 8 && bytes.size() != 16) return {KYTESTORE_CORRUPTION, "invalid key-to-rank record"};
  p.rank = encoding::Read(bytes.substr(0, 8));
  if (bytes.size() == 16) p.deadline = encoding::Read(bytes.substr(8));
  if (!p.rank || (bytes.size() == 16 && !p.deadline)) return {KYTESTORE_CORRUPTION, "invalid rank or expiry"};
  return {};
}

Status BucketStore::RecoverPolicy() {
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
  // A separated value only contributes an index to SST raw_value_size. Include all live BlobDB files
  // (even their garbage) to get an upper bound without fetching every value on reopen.
  auto version = [&](uint64_t& v) {
    return db_->GetIntProperty(handles_[kData], engine::DB::Properties::kCurrentSuperVersionNumber, &v);
  };
  uint64_t before, after, blob_bytes;
  if (!version(before) || !db_->GetIntProperty(handles_[kData], engine::DB::Properties::kLiveBlobFileSize, &blob_bytes))
    return {KYTESTORE_IO_ERROR, "cannot read live BlobDB file sizes"};
  engine::TablePropertiesCollection tables;
  auto status = db_->GetPropertiesOfAllTables(handles_[kData], &tables);
  if (!status.ok()) return EngineStatus(status);
  // Compaction can move inline values into a new blob between samples. Reconcile on the first write
  // under pressure if they came from different versions.
  if (!version(after) || before != after) {
    admission_ = {capacity_, true};
    return {};
  }
  admission_ = {blob_bytes, true};
  for (const auto& t : tables) {
    for (auto size : {t.second->raw_key_size, t.second->raw_value_size})
      admission_.bytes += std::min(UINT64_MAX - admission_.bytes, size);
  }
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
  if (next.deadline) encoding::Append(record, next.deadline, 8);
  s = batch.Put(cf, lookup, record);
  if (s.ok()) s = batch.Put(cf, Ordered(kByRank, next.rank), key);
  return EngineStatus(s);
}

Status BucketStore::Promote(std::string_view key, Policy old) {
  if (old.rank == latest_) return {};
  if (latest_ == UINT64_MAX) return {KYTESTORE_NO_SPACE, "bucket access sequence exhausted"};
  engine::WriteBatch batch;
  auto s = StagePolicy(batch, key, old, {latest_ + 1, old.deadline});
  if (s.ok()) s = Commit(batch, false);
  if (s.ok()) ++latest_;
  return s;
}

Status BucketStore::Evict(engine::WriteBatch& batch, std::string_view replacing, uint64_t limit, uint64_t now,
                          Admission& budget) {
  // One bucket lock serializes the plan and commit. Read the ordered prefixes without materializing a victim list.
  std::unique_ptr<engine::Iterator> it(db_->NewIterator({}, handles_[kPolicy]));
  for (const auto prefix : {kByExpiry, kByRank}) {
    if (prefix == kByRank && budget.upper_bound) {
      auto s = Reconcile(replacing, now, budget);
      if (!s.ok()) return s;
    }
    if (budget.bytes <= limit) return {};
    for (it->Seek(prefix); it->Valid() && budget.bytes > limit; it->Next()) {
      const auto row = it->key().ToStringView();
      if (!row.starts_with(prefix)) break;
      if (row.size() < prefix.size() + 8 || (prefix == kByRank && row.size() != prefix.size() + 8))
        return {KYTESTORE_CORRUPTION, "malformed eviction index"};
      auto number = encoding::Read(row.substr(prefix.size(), 8));
      if (!number) return {KYTESTORE_CORRUPTION, "zero policy rank or deadline"};
      if (prefix == kByExpiry && number > now) break;
      const auto key = prefix == kByExpiry ? row.substr(prefix.size() + 8) : it->value().ToStringView();
      if (key == replacing) continue;
      Policy victim;
      auto s = Lookup(key, victim);
      if (!s.ok()) return s;
      if (!victim.rank || number != (prefix == kByExpiry ? victim.deadline : victim.rank))
        return {KYTESTORE_CORRUPTION, "eviction index differs from lookup record"};
      // Iterators still see the ranks of expired keys staged in the first pass.
      if (prefix == kByRank && victim.deadline && victim.deadline <= now) continue;
      s = Retire(batch, key, victim, {}, budget, now);
      if (!s.ok()) return s;
    }
    if (!it->status().ok()) return EngineStatus(it->status());
    if (budget.bytes <= limit) return {};
  }
  return {KYTESTORE_CORRUPTION, "incomplete eviction index"};
}
}  // namespace kytestore::cache
