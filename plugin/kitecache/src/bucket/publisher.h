#pragma once
#include "bucket/files.h"
#include "shard/ownership.h"

namespace kytestore::kitecache {
// The shard serializes recovery, manual barriers, native publications and GC on its control mutex.
// Publication does not hold the KV mutex while waiting for a flush or a head update.
class Publisher {
 public:
  Publisher(const Sdk&, const KiteCacheOptions&, const std::string& identity, uint32_t bucket, Ownership&,
            const BucketResources&);
  Status Open(const KiteCacheOptions&, const BucketResources&, bool clean, std::unique_ptr<BucketStore>&);
  Status Publish(BucketStore&, std::mutex& local, bool manual);
  void Collect() noexcept;
  NamespaceUsage Usage() const { return files_.Usage(); }
  bool Pending();
  bool RecoveryPending() const;
  void Quarantine();
  // After draining the engine, return true only if an empty replacement is already required.
  bool BeginRecovery();
  void Restored();
  void RequestFlush();

 private:
  class Events;
  const std::shared_ptr<Events> events_;  // Only notifies the worker. RocksDB can retain it during destruction.
  const uint32_t bucket_;                 // Persistent head slot, independent of the current shard.
  Ownership& ownership_;                  // Current grant. Renewals run independently of transfers.
  bool collect_ = false;                  // Under the control lock. Coalesce cleanup across several published heads.
  FailedRead check_;                      // Failed immutable range retained across retries of the same published head.
  RemoteFiles files_;                     // Last confirmed directory and immutable objects.
};
}  // namespace kytestore::kitecache
