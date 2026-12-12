#pragma once
#include "bucket/files.h"
#include "shard/ownership.h"

namespace kytestore::cache {
// The shard serializes recovery, manual barriers, native publications and GC on its control mutex.
// The local KV mutex is never held during remote IO.
class Publisher {
 public:
  Publisher(const Sdk&, const Options&, const std::string& identity, uint32_t bucket, Ownership&);
  Status Open(const Options&, const BucketMemory&, bool clean, std::unique_ptr<BucketStore>&);
  Status Publish(BucketStore&, std::mutex& local, bool manual);
  void Collect() noexcept;
  bool Pending();
  void Schedule();

 private:
  class Events;
  const std::shared_ptr<Events> events_;  // Only notifies the worker. RocksDB can retain it during destruction.
  const uint32_t bucket_;                 // Persistent head slot, independent of the current shard.
  Ownership& ownership_;                  // Current grant. Renewals run independently of transfers.
  bool collect_ = false;                  // Under the control lock. Coalesce cleanup across several published heads.
  RemoteFiles files_;                     // Last confirmed directory and immutable objects.
};
}  // namespace kytestore::cache
