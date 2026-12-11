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
  PeerOptions peer{};        // Reachable address, read-only role and local peer-network limits.
  uint32_t wait_ms = 30000;  // Budget for waiting for a concurrent initializer, in milliseconds.
  RecoveryPolicy recovery_policy = RecoveryPolicy::kBestEffort;  // Per opener, independent of the shared geometry.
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
  Status Initialize(const Sdk& sdk, const Options&);
  void Close();
  PeerInfo Info() const;
  BlobId DescriptorId() const;
  Status Topology(TopologySnapshot&) const;
  // Zero-based bucket ID. Returns UNSUPPORTED until statistics are available. Errors leave usage unchanged.
  Status GetBucketUsage(uint32_t bucket_id, BucketUsage& usage) const;
  // The initial data plane supports one shard and one bucket. Keys and values are binary. TTL is in milliseconds,
  // zero means no expiration. Get returns NOT_FOUND on miss. Output arguments change only on success.
  Status Put(std::string_view key, std::string_view value, uint64_t ttl_ms = 0) const;
  Status Get(std::string_view key, std::string& value) const;
  Status Delete(std::string_view key) const;
  Status Exist(std::string_view key, bool& found) const;
  Status Touch(std::string_view key, uint64_t ttl_ms) const;
  // Flush both MemTables and publish their native files. Close attempts this without reporting errors.
  Status Flush() const;

 private:
  struct Instance;
  std::unique_ptr<Instance> instance_;  // Set only after descriptor verification and peer registration.
};
}  // namespace kytestore::cache
