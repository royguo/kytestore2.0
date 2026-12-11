#pragma once
#include <condition_variable>
#include <mutex>
#include <thread>

#include "bucket/files.h"
#include "kytestore/cache/cache.h"

namespace kytestore::cache {
enum class Operation { Put, Get, Delete, Exist, Touch };

// One independently fenced bucket. Only private stores reachable through this object may serve requests.
class Bucket {
 public:
  Bucket(const Sdk&, const PluginTopology&, const Options&, std::string identity);
  ~Bucket();
  Status Start(uint64_t sdk_id, RecoveryPolicy policy);
  void Stop();
  Status Apply(Operation, std::string_view key, std::string_view value, uint64_t ttl_ms, std::string& result);
  Status Read(const PeerConnection&, Operation, std::string_view key, std::string& result);
  Status Handle(std::string_view request, std::string& result);
  Status Flush();

 private:
  Status Owner(uint64_t& sdk_id) const;
  Status OpenLocked(bool clean = false);
  Status ValidateLocked();
  Status FlushLocked(bool manual);
  void TryFlushLocked(bool manual);
  void ReleaseLocked();
  void PublishFlushes();
  class Heartbeat;
  class FlushEvents;
  const Sdk& sdk_;                        // Blob client for the lifetime of this instance.
  const PluginTopology& topology_;        // Supplies the currently elected writer for bucket zero.
  uint16_t ns_;                           // Business namespace of the lease and data.
  uint64_t capacity_;                     // Logical byte budget for this bucket.
  bool read_only_;                        // Read-only members forward reads to the elected writer.
  uint32_t lease_ms_;                     // Lifetime of each MS grant, in milliseconds.
  std::string resource_;                  // Namespace-local MS writer lease for this bucket.
  RemoteFiles files_;                     // Reuses immutable SSTs reachable from the active directory.
  std::mutex mutex_;                      // Serializes local access, directory publication and ownership changes.
  std::shared_ptr<FlushEvents> events_;   // A native MemTable flush wakes the publisher.
  std::thread worker_;                    // Sleeps until a native flush or shutdown.
  std::unique_ptr<Heartbeat> heartbeat_;  // Renews the exact grant independently of file transfers.
  uint64_t sdk_id_ = 0;                   // Zero until RS peer registration completes.
  bool stopping_ = false;                 // Protected by mutex_.
  kytestore_lease_state_t grant_{};       // Current writer lease and remote directory pointer.
  std::unique_ptr<BucketStore> store_;    // Bound to exactly one grant. Discarded on uncertain ownership.
};
}  // namespace kytestore::cache
