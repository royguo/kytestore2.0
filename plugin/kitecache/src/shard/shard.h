#pragma once
#include <shared_mutex>

#include "bucket/bucket.h"
#include "eviction/worker.h"
#include "shard/plan.h"

namespace kytestore::kitecache {
// Each active shard has one renewal stream, one publisher and one local eviction worker.
class Shard {
 public:
  Shard(const Sdk&, const PeerConnection&, const PluginTopology&, const KiteCacheOptions&, std::string identity);
  ~Shard() { Stop(); }
  Status Start(PeerInfo);
  void Stop();
  Status Snapshot(ShardSnapshot&) const;
  Status BucketOwner(uint32_t bucket, uint64_t& sdk_id) const;
  Status Usage(uint32_t bucket, BucketUsage&) const;
  EvictionStats Stats() const {
    auto stats = eviction_.Stats();
    if (resources_) {
      stats.compactions = resources_->compactions->load();
      stats.bucket_rebuilds = resources_->rebuilds.load();
    }
    return stats;
  }
  HouseCleanerStats CleaningStats() const { return cleaner_.Stats(); }
  Status Move(uint64_t, std::string_view, const std::vector<BucketMove>&, uint64_t&);
  Status Apply(const Request&, std::string& result);
  Status Handle(uint64_t source, std::string_view request, std::string& result);
  Status Flush();

 private:
  struct Target {
    Plan plan;                  // Complete RS override snapshot.
    bool elected = false;       // The first live writable member of this shard.
    std::vector<uint32_t> ids;  // All effective buckets for this member, including temporary takeover.
  };
  using Buckets = std::map<uint32_t, std::unique_ptr<Bucket>>;
  Status Execute(Bucket&, const Request&, std::string& result);
  Status ResolveWriter(uint16_t shard, uint64_t& sdk_id) const;
  Status LocalUsage(uint32_t bucket, BucketUsage&) const;
  Status Observe(Target&) const;
  Status Reconcile(bool initial);
  Status Activate(Target&, bool clean);
  void Retire(bool drain);
  void Maintain();
  void Wake();
  Status Publish(Buckets&, bool manual);
  const Sdk& sdk_;                              // Borrowed through final release.
  const PeerConnection& peer_;                  // Peer registration and route snapshots outlive Stop.
  const PluginTopology& topology_;              // RS membership scoped to this cache namespace.
  const KiteCacheOptions options_;              // Immutable geometry and local engine settings.
  const std::string identity_;                  // Formatted descriptor ID, fixed across shard changes.
  ResourceTopology assignments_;                // Sparse bucket overrides scoped by the descriptor.
  Ownership ownership_;                         // Sole writer grant for the installed set.
  std::unique_ptr<BucketResources> resources_;  // Shared across the SDK's local RocksDB instances.
  PeerInfo self_{};                             // Stable RS member and role after registration.
  std::mutex control_;                 // Serializes acquire, release, publication and GC. Never acquired by KV calls.
  mutable std::shared_mutex gate_;     // Pins the installed set until a foreground call completes. No RPC during swaps.
  Plan routes_;                        // Last installed logical assignment for local inspection and peer routing.
  Buckets buckets_;                    // Local stores visible together under gate_.
  HouseCleaner cleaner_;               // Runs on the controller, serialized with head publication and grant changes.
  EvictionWorker eviction_;            // Joins before any bucket from the current serving set is released.
  std::vector<uint32_t> installed_;    // Sorted IDs of the complete admitted set.
  std::vector<uint32_t> pending_;      // Candidate reassignment awaiting a second observation.
  bool pending_valid_ = false;         // Empty is a valid target, distinct from no pending change.
  bool active_ = false;                // A writer may hold an empty set and still have a valid grant.
  std::atomic<bool> stale_{false};     // Coalesced route recheck on the next maintenance tick.
  std::atomic<bool> stopping_{false};  // Reject peers before the final barrier.
  std::mutex wake_mutex_;              // Protects wakeups independent of remote I/O.
  std::condition_variable wake_;       // Periodic maintenance, explicit invalidation and shutdown.
  bool signaled_ = false;              // A pending wake is retained across a concurrent wait.
  std::thread worker_;                 // Reconciles topology, handles native flush and retires old objects.
};
}  // namespace kytestore::kitecache
