#pragma once
#include "bucket/files.h"
#include "bucket/ownership.h"

namespace kytestore::cache {
// The bucket serializes recovery, manual barriers, native publications and GC on its control mutex.
// The local KV mutex is never held during remote IO.
class Publisher {
 public:
  Publisher(const Sdk&, const Options&, const std::string& identity, Ownership&);
  Status Open(const Options&, bool clean, std::unique_ptr<BucketStore>&);
  Status Publish(BucketStore&, std::mutex& local, bool manual);
  void Collect() noexcept;
  void Wake();
  bool Wait(uint32_t timeout_ms);

 private:
  class Events;
  const std::shared_ptr<Events> events_;  // Only notifies the worker. RocksDB can retain it during destruction.
  Ownership& ownership_;                  // Current grant. Renewals run independently of transfers.
  bool collect_ = false;                  // Under the control lock. Coalesce cleanup across several published heads.
  RemoteFiles files_;                     // Last confirmed directory and immutable objects.
};
}  // namespace kytestore::cache
