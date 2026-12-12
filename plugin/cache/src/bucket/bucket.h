#pragma once
#include "bucket/publisher.h"

namespace kytestore::cache {
enum class Operation { Put, Get, Delete, Exist, Touch };

// Private RocksDB and eviction budget for a single member of the active shard snapshot.
// One shard controller owns the grant, file lifecycle and maintenance thread for all its buckets.
class Bucket {
 public:
  Bucket(const Sdk&, const Options&, const std::string& identity, uint32_t id, Ownership&, const BucketMemory&);
  Status Prepare(bool clean);
  Status Apply(Operation, std::string_view key, std::string_view value, uint64_t ttl_ms, std::string& result);
  Status Flush(bool manual);
  void Collect() { publisher_.Collect(); }

 private:
  Options options_;                     // This bucket's share of total capacity and the common local engine settings.
  Ownership& ownership_;                // One shard grant covers the entire lifetime of this bucket.
  const BucketMemory& memory_;          // Shard-wide RocksDB budget, shared across private stores.
  Publisher publisher_;                 // Bound to this bucket's persistent slot.
  std::mutex local_;                    // Serializes KV operations and protects lazy creation and revision sampling.
  std::unique_ptr<BucketStore> store_;  // Never replaced during a grant. Empty buckets open on their first Put.
};
}  // namespace kytestore::cache
