#include "bucket/bucket.h"

namespace kytestore::cache {
Bucket::Bucket(const Sdk& sdk, const Options& o, const std::string& identity, uint32_t id, Ownership& ownership,
               const BucketMemory& memory)
    : options_(o), ownership_(ownership), memory_(memory), publisher_(sdk, o, identity, id, ownership) {
  // Remainder bytes belong to the lowest IDs. Capacity never changes on reassignment.
  options_.capacity_bytes = o.capacity_bytes / o.bucket_count + (id < o.capacity_bytes % o.bucket_count);
}

Status Bucket::Prepare(bool clean) { return publisher_.Open(options_, memory_, clean, store_); }

Status Bucket::Apply(Operation op, std::string_view key, std::string_view value, uint64_t ttl, std::string& result) {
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
        s = store_->Put(key, value, ttl);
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
