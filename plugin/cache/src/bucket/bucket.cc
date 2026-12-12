#include "bucket/bucket.h"

namespace kytestore::cache {
Bucket::Bucket(const Sdk& sdk, const Options& o, const std::string& identity, uint32_t id, Ownership& ownership,
               const BucketResources& resources)
    : options_(o),
      ownership_(ownership),
      resources_(resources),
      publisher_(sdk, o, identity, id, ownership, resources) {
  // Remainder bytes belong to the lowest IDs. Capacity never changes on reassignment.
  options_.capacity_bytes = o.capacity_bytes / o.bucket_count + (id < o.capacity_bytes % o.bucket_count);
}

Status Bucket::Prepare(bool clean) { return publisher_.Open(options_, resources_, clean, store_); }

Status Bucket::Apply(Operation op, std::string_view key, std::string_view value, uint64_t ttl, std::string& result,
                     Reclaimed* victims) {
  std::lock_guard lock(local_);
  if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
  try {
    Status s;
    if (!store_) {
      if (op == Operation::Exist) {
        result = "0";
        return {};
      }
      if (op == Operation::Delete) return {};
      if (op != Operation::Put) return {KYTESTORE_NOT_FOUND};
      s = Prepare(false);
      if (!s.ok()) return s;
    }
    // The shard owns the temporary result until it rechecks the grant after this call.
    switch (op) {
      case Operation::Put:
        s = store_->Put(key, value, ttl, victims);
        break;
      case Operation::Get:
        s = store_->Get(key, result);
        break;
      case Operation::Delete:
        s = store_->Delete(key);
        break;
      case Operation::Exist: {
        bool found = false;
        s = store_->Exist(key, found);
        if (s.ok()) result = found ? "1" : "0";
        break;
      }
      case Operation::Touch:
        s = store_->Touch(key, ttl);
        break;
    }
    if (s.code == KYTESTORE_CORRUPTION || s.code == KYTESTORE_IO_ERROR) ownership_.Revoke();
    return s;
  } catch (const std::bad_alloc&) {
    ownership_.Revoke();
    return {KYTESTORE_OUT_OF_MEMORY};
  }
}

Status Bucket::Maintain(std::atomic<bool>& canceled, EvictionVisit& visit) try {
  std::lock_guard lock(local_);
  if (!store_ || canceled || !ownership_.Live()) return {};
  visit.visited = true;
  auto s = store_->Sweep(options_.eviction, visit.removed);
  if (!s.ok()) {
    ownership_.Revoke();
    return s;
  }
  // A cold bucket may never fill a MemTable after losing its last key. Ask the publisher to
  // flush both CFs together. The engine owns all physical merges, including delete-heavy files.
  if (store_->HasDeletes() && Clock::now() >= next_delete_flush_) {
    publisher_.RequestFlush();
    next_delete_flush_ = Clock::now() + std::chrono::milliseconds(options_.eviction.delete_flush_interval_ms);
  }
  return {};
} catch (const std::bad_alloc&) {
  ownership_.Revoke();
  return {KYTESTORE_OUT_OF_MEMORY};
}

Status Bucket::Usage(BucketUsage& result) {
  std::lock_guard lock(local_);
  if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
  BucketUsage next;
  if (store_) {
    auto s = store_->UserWrittenBytes(next.user_written_bytes);
    if (!s.ok()) return s;
    auto published = publisher_.Usage();
    next.logical_bytes = published.logical_bytes;
    next.physical_bytes = published.physical_bytes;
  }
  if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
  result = next;
  return {};
}

void Bucket::Collect() {
  {
    // Synchronize with lazy creation. The store is never replaced while this grant is active.
    std::lock_guard lock(local_);
    if (!store_) return;
  }
  publisher_.Collect();
}

Status Bucket::Flush(bool manual) try {
  if (!manual && !publisher_.Pending()) return {};
  BucketStore* db;
  {
    std::lock_guard lock(local_);
    db = store_.get();
  }
  return db ? publisher_.Publish(*db, local_, manual) : Status{};
} catch (const std::bad_alloc&) {
  ownership_.Revoke();
  return {KYTESTORE_OUT_OF_MEMORY};
}
}  // namespace kytestore::cache
