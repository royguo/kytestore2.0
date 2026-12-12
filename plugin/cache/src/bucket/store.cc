#include "bucket/store.h"

#include <rocksdb/cache.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/table.h>
#include <rocksdb/write_batch.h>
#include <rocksdb/write_buffer_manager.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>

namespace kytestore::cache {
static uint64_t Deadline(uint64_t now, uint64_t ttl_ms) {
  return ttl_ms ? now + std::min(ttl_ms, UINT64_MAX - now) : 0;
}

Status EngineStatus(const engine::Status& s) {
  if (s.ok()) return {};
  auto code = s.IsNotFound() ? KYTESTORE_NOT_FOUND : s.IsCorruption() ? KYTESTORE_CORRUPTION : KYTESTORE_IO_ERROR;
  return {code, s.ToString()};
}

BucketStore::BucketStore(uint64_t capacity, BucketClock clock) : clock_(clock), capacity_(capacity) {}

BucketStore::~BucketStore() {
  cursor_.reset();
  if (db_) {
    for (auto* h : handles_) db_->DestroyColumnFamilyHandle(h).PermitUncheckedError();
    db_.reset();
  }
  std::error_code ec;
  if (!directory_.empty()) std::filesystem::remove_all(directory_, ec);
}

Status BucketStore::Prepare() {
  if (!directory_.empty()) return {};
  // Every opener uses an isolated local directory. Only explicitly downloaded files can be reused.
  std::error_code ec;
  auto tmp = std::filesystem::temp_directory_path(ec);
  if (ec) return {KYTESTORE_IO_ERROR, "cannot find a cache scratch directory"};
  auto path = (tmp / "kytestore-cache-XXXXXX").string();
  if (!mkdtemp(path.data())) return {KYTESTORE_IO_ERROR, "cannot create a private bucket directory"};
  directory_ = std::move(path);
  return EngineStatus(options_.env->CreateDir(Path()));
}

BucketMemory::BucketMemory(uint64_t bytes) {
  engine::LRUCacheOptions options;
  options.capacity = bytes;
  blocks = options.MakeSharedCache();
  buffers = std::make_shared<engine::WriteBufferManager>(bytes / 2, blocks);
}

Status BucketStore::Open(std::shared_ptr<engine::EventListener> listener, bool restored, const Options& local,
                         const BucketMemory* shared) {
  auto ready = Prepare();
  if (!ready.ok()) return ready;
  if (listener) options_.listeners.push_back(std::move(listener));
  writes_.disableWAL = true;
  options_.atomic_flush = true;
  // Both CFs keep automatic MemTable flushing. Only the shard eviction worker may select compactions.
  options_.disable_auto_compactions = true;
  options_.periodic_compaction_seconds = 0;
  options_.ttl = 0;
  options_.create_if_missing = options_.create_missing_column_families = !restored;
  options_.max_manifest_file_size = 4u << 20;
  options_.compression = engine::kNoCompression;
  options_.paranoid_checks = true;
  options_.avoid_flush_during_shutdown = true;
  options_.write_buffer_size = local.memtable_bytes;
  options_.target_file_size_base = 32u << 20;

  // Reserve MemTable memory against the same LRU as blocks, indexes and separated values. Start flushing
  // at half the budget, leaving room for hot reads. Pinned data and in-flight writes can exceed the target.
  std::unique_ptr<BucketMemory> single;
  if (!shared) {
    single = std::make_unique<BucketMemory>(local.max_memory_bytes);
    shared = single.get();
  }
  const auto& cache = shared->blocks;
  // Backpressure comes from the per-CF buffer limit. Waiting here for all pinned MemTables to be freed
  // can deadlock a policy promotion while its data iterator still owns the row being returned.
  options_.max_write_buffer_number = 2;
  options_.write_buffer_manager = shared->buffers;
  engine::BlockBasedTableOptions table;
  table.block_cache = cache;
  table.cache_index_and_filter_blocks = true;
  options_.table_factory.reset(engine::NewBlockBasedTableFactory(table));
  engine::ColumnFamilyOptions data(options_);
  data.compaction_filter_factory = MakeTtlFilterFactory(clock_);
  data.enable_blob_files = local.blob_threshold_bytes != 0;
  data.min_blob_size = local.blob_threshold_bytes;
  data.blob_file_size = options_.target_file_size_base;
  data.enable_blob_garbage_collection = true;
  // Limit relocation of still-live values on overlapping L0 compactions. Revisit old files with heavy garbage.
  data.blob_garbage_collection_age_cutoff = 0.10;
  data.blob_garbage_collection_force_threshold = 0.75;
  data.blob_cache = cache;

  // Policy has exact K/ point lookups and small ordered records. Keep these inline even at a one-byte threshold.
  engine::ColumnFamilyOptions policy(options_);
  table.filter_policy.reset(engine::NewBloomFilterPolicy(10));
  policy.table_factory.reset(engine::NewBlockBasedTableFactory(table));
  std::vector<engine::ColumnFamilyDescriptor> columns{{engine::kDefaultColumnFamilyName, data}, {"policy", policy}};
  auto s = engine::DB::Open(options_, Path(), columns, &handles_, &db_);
  if (!s.ok()) return EngineStatus(s);
  return restored ? RecoverPolicy() : Status{};
}

Status BucketStore::Flush() {
  engine::FlushOptions options;
  options.wait = true;
  return EngineStatus(db_->Flush(options, handles_));
}

Status BucketStore::CheckPut(std::string_view key, std::string_view value) const {
  // Allow adding a deadline later. Reserve space for the RocksDB sequence/type trailer and length varints.
  constexpr size_t kMaxBytes = UINT32_MAX - BucketKey::kMaxSuffix - 8 - 2 * 5;
  if (key.size() >= BucketKey::kWithDeadline || key.size() > kMaxBytes || value.size() > kMaxBytes - key.size() ||
      std::count(key.begin(), key.end(), '\0') > static_cast<int64_t>(kMaxBytes - key.size() - value.size()))
    return {KYTESTORE_REQUEST_TOO_LARGE, "RocksDB key or value exceeds its record format"};
  if (uint64_t{1} + key.size() + value.size() > capacity_) return {KYTESTORE_NO_SPACE, "entry exceeds bucket capacity"};
  return {};
}

Status BucketStore::Commit(engine::WriteBatch& batch, bool data_changed) {
  // A data iterator pins its read sequence. Policy-only writes leave the data view valid.
  if (data_changed) cursor_.reset();
  auto s = db_->Write(writes_, &batch);
  if (s.ok()) ++revision_;
  return EngineStatus(s);
}

bool BucketStore::NeedsSpace(std::string_view key, std::string_view value) const {
  // An upper bound is enough for the common path. Only the worker may reconcile it or walk the LRU.
  return admission_.bytes >= capacity_ || key.size() >= capacity_ - admission_.bytes ||
         value.size() >= capacity_ - admission_.bytes - key.size();
}

Status BucketStore::Put(std::string_view key, std::string_view value, uint64_t ttl_ms, Reclaimed* removed) {
  auto s = CheckPut(key, value);
  if (!s.ok()) return s;
  Policy old;
  s = Lookup(key, old);
  if (!s.ok()) return s;
  const auto now = clock_();
  if (latest_ == UINT64_MAX) return {KYTESTORE_NO_SPACE, "bucket access sequence exhausted"};
  const Policy next{latest_ + 1, Deadline(now, ttl_ms)};
  const auto cost = uint64_t{1} + key.size() + value.size();
  auto budget = admission_;
  engine::WriteBatch batch;
  // The iterator used for eviction still sees the old binding. Exclude it from the victim set.
  if (old.rank) {
    s = Retire(batch, key, old, next, budget, now);
  } else {
    s = StagePolicy(batch, key, {}, next);
  }
  if (!s.ok()) return s;
  Reclaimed victims;
  if (budget.bytes > capacity_ - cost) {
    s = Evict(batch, {key, capacity_ - cost, capacity_ - cost, UINT64_MAX}, now, budget, victims);
    if (!s.ok()) return s;
  }
  auto put = batch.Put(handles_[kData], BucketKey::Encode(key, next.deadline), value);
  if (!put.ok()) return EngineStatus(put);
  s = Commit(batch, true);
  if (s.ok()) {
    if (removed) *removed = victims;
    if (victims.Count()) deleted_ = true;
    latest_ = next.rank;
    budget.bytes += cost;
    admission_ = budget;
  }
  return s;
}

Status BucketStore::Seek(std::string_view key, uint64_t& deadline) {
  if (key.size() >= BucketKey::kWithDeadline) return {KYTESTORE_NOT_FOUND};
  if (!cursor_) {
    engine::ReadOptions options;
    options.allow_unprepared_value = true;
    cursor_.reset(db_->NewIterator(options, handles_[kData]));
    cursor_mru_ = false;
  }
  const auto target = BucketKey::SeekKey(key);
  // Consecutive MRU hits reuse the pinned row. Every data mutation drops the iterator.
  if (!cursor_mru_ || !cursor_->Valid() || !cursor_->key().ToStringView().starts_with(target)) {
    cursor_mru_ = false;
    cursor_->Seek(target);
  }
  if (!cursor_->Valid()) {
    auto s = cursor_->status();
    return s.ok() ? Status{KYTESTORE_NOT_FOUND} : EngineStatus(s);
  }
  auto row = cursor_->key().ToStringView();
  if (!row.starts_with(target)) return {KYTESTORE_NOT_FOUND};
  uint32_t length;
  if (!BucketKey::Parse(row, length, deadline) || length != key.size() ||
      row.size() != target.size() + (deadline ? 12 : 4))
    return {KYTESTORE_CORRUPTION, "invalid cache key footer"};
  if (deadline && clock_() >= deadline) return {KYTESTORE_NOT_FOUND};
  return {};
}

Status BucketStore::ReadValue(std::string_view key, Policy& entry, std::string_view& value) {
  uint64_t deadline;
  auto s = Seek(key, deadline);
  if (!s.ok()) return s;
  if (cursor_mru_) {
    entry = {latest_, deadline};
  } else {
    s = Lookup(key, entry);
    if (!s.ok()) return s;
    if (!entry.rank || entry.deadline != deadline) return {KYTESTORE_CORRUPTION, "cache policy differs from data"};
    if (!cursor_->PrepareValue()) return EngineStatus(cursor_->status());
  }
  value = cursor_->value().ToStringView();
  if (deadline && clock_() >= deadline) return {KYTESTORE_NOT_FOUND};
  return {};
}

Status BucketStore::Get(std::string_view key, std::string& value) {
  Policy entry;
  std::string_view data;
  auto s = ReadValue(key, entry, data);
  if (s.ok()) s = Promote(key, entry);
  if (s.ok()) {
    cursor_mru_ = true;
    value.assign(data);
  }
  return s;
}

Status BucketStore::Exist(std::string_view key, bool& found) {
  uint64_t deadline;
  auto s = Seek(key, deadline);
  if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
  found = s.ok();
  return {};
}

Status BucketStore::Delete(std::string_view key) {
  Policy old;
  auto s = Lookup(key, old);
  if (!s.ok() || !old.rank) return s;
  engine::WriteBatch batch;
  auto budget = admission_;
  s = Retire(batch, key, old, {}, budget, clock_());
  if (s.ok()) s = Commit(batch, true);
  if (s.ok()) {
    admission_ = budget;
    deleted_ = true;
  }
  return s;
}

Status BucketStore::Touch(std::string_view key, uint64_t ttl_ms) {
  const auto now = clock_();
  Policy old;
  std::string_view value;
  auto s = ReadValue(key, old, value);
  if (!s.ok()) return s;
  const Policy next{latest_ + 1, Deadline(now, ttl_ms)};
  if (next.deadline == old.deadline) return Promote(key, old);
  if (!next.rank) return {KYTESTORE_NO_SPACE, "bucket access sequence exhausted"};
  engine::WriteBatch batch;
  auto d = batch.Delete(handles_[kData], cursor_->key());
  if (d.ok()) d = batch.Put(handles_[kData], BucketKey::Encode(key, next.deadline), value);
  if (!d.ok()) return EngineStatus(d);
  s = StagePolicy(batch, key, old, next);
  if (s.ok()) s = Commit(batch, true);
  if (s.ok()) latest_ = next.rank;
  return s;
}
}  // namespace kytestore::cache
