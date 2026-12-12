#pragma once
#include <memory>

#include "kytestore/cpp/peer.h"
namespace kytestore::cache {
enum class RecoveryPolicy {
  kBestEffort,  // Reuse readable remote files. Unflushed updates and deletes may be lost after a crash.
  kCleanStart,  // Start empty once, at writer initialization. Requires exclusive ownership of the bucket.
};

struct Options {
  uint64_t capacity_bytes = 0;  // Required total cache capacity across all buckets, in bytes.
  uint16_t shard_count = 0;     // Required immutable shard count, 1 through 65,535.
  uint32_t bucket_count = 0;    // Required immutable number of independently managed buckets.
  uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID;  // One cache per namespace. Zero selects ID 1.
  // Membership and peer limits. lease_ms also sets the bucket lease (default 9 s, local cutoff at 8 s).
  PeerOptions peer{};
  uint32_t wait_ms = 30000;  // Budget for waiting for a concurrent initializer, in milliseconds.
  RecoveryPolicy recovery_policy = RecoveryPolicy::kBestEffort;  // Per opener, independent of the shared geometry.
  // All members agree on protection for native SST and BlobDB files. EC uses three replicas for small control files.
  ReplicaType replica_type = ReplicaType::Replica;  // Replica, EcAw (aligned) or EcUaw (unaligned).
  uint16_t replica_count = 0;  // 1..64 copies, zero selects three for Replica and is required for EC.
  EcLayout ec{};               // EC stripe geometry, zero selects the Blob SDK defaults. Leave empty for Replica.
  // Local writer settings can change on reopen. They do not change the namespace's capacity.
  uint64_t memtable_bytes = 16ULL << 20;  // Per-CF write buffer target, 64 KiB through 64 GiB.
  // Soft budget shared by MemTables, blocks, indexes and values. At least 4 MiB and twice memtable_bytes.
  // Pinned entries and in-flight writes can exceed the budget. Process and transport overhead are separate.
  uint64_t max_memory_bytes = 128ULL << 20;
  // Separate values at or above this size in bytes on flush. Zero keeps new values inline.
  uint64_t blob_threshold_bytes = 16ULL << 10;
  // Target MiB/s for the gap after an acknowledged file fragment. Zero disables initial pacing.
  // Single-fragment files have no gap. A retry after a busy response uses a slower rate.
  uint32_t upload_mib_per_second = 400;
};
// Estimated current occupancy of a single bucket. All sizes are in bytes.
struct BucketUsage {
  uint64_t user_written_bytes = 0;  // Live user key and value bytes, excluding engine overhead and old versions.
  uint64_t logical_bytes = 0;       // Data retained by the bucket's Blobs, counted once before replication.
  uint64_t physical_bytes = 0;      // Occupied storage for those Blobs, including redundancy and allocation overhead.
};

class Cache {
 public:
  Cache();
  ~Cache();
  Cache(const Cache&) = delete;
  Cache& operator=(const Cache&) = delete;
  // The caller owns sdk through Close. Serialize Initialize/Close with all uses of this instance.
  // Initialize registers the peer and loads routes. An elected writer restores its private store here.
  // Standby writers join successfully and return BUSY for KV requests until background takeover completes.
  Status Initialize(const Sdk& sdk, const Options&);
  void Close();
  PeerInfo Info() const;
  BlobId DescriptorId() const;
  // Explicit discovery request to RS. Normal reads use the background snapshot.
  Status Topology(TopologySnapshot&) const;
  // Zero-based bucket ID. Returns UNSUPPORTED until statistics are available. Errors leave usage unchanged.
  Status GetBucketUsage(uint32_t bucket_id, BucketUsage& usage) const;
  // The initial data plane supports one shard and one bucket. Keys and values are binary. TTL is in milliseconds,
  // zero means no expiration. Get returns NOT_FOUND on miss. Output arguments change only on success.
  // Owner calls use the local lease window and RocksDB. A successful mutation can be lost before Flush.
  // Read-only Get and Exist forward to the elected owner. A stale route can return UNAVAILABLE.
  // Ownership changes may return BUSY or CONFLICT, including when a call outlives its local grant.
  Status Put(std::string_view key, std::string_view value, uint64_t ttl_ms = 0) const;
  Status Get(std::string_view key, std::string& value) const;
  Status Delete(std::string_view key) const;
  Status Exist(std::string_view key, bool& found) const;
  Status Touch(std::string_view key, uint64_t ttl_ms) const;
  // Wait for remote publication of all local batches preceding this barrier. Concurrent operations can
  // continue during upload. Close attempts a final flush without reporting errors.
  Status Flush() const;

 private:
  struct Instance;
  std::unique_ptr<Instance> instance_;  // Set only after descriptor verification and peer registration.
};
}  // namespace kytestore::cache
