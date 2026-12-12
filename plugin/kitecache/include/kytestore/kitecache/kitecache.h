#pragma once
#include <memory>
#include <vector>

#include "kytestore/cpp/peer.h"
namespace kytestore::kitecache {
enum class Compression { kNone, kSnappy };

enum class RecoveryPolicy {
  kBestEffort,  // Reuse readable remote files. Unflushed updates and deletes may be lost after a crash.
  kCleanStart,  // Start empty once, at writer initialization. Requires exclusive ownership of the bucket.
};

// Local settings for the single eviction worker of an active writer. They can change on reopen.
struct EvictionOptions {
  uint32_t interval_ms = 1000;      // Delay between background rounds in milliseconds, at least one.
  uint32_t buckets_per_round = 64;  // Maximum holdings visited per round in rotating order, at least one.
  uint32_t keys_per_batch = 256;    // Max removals per periodic bucket visit, 1..65536. Pressure writes are atomic.
  uint32_t high_watermark_percent = 95;  // Start trimming at this percentage of each bucket's capacity, at most 100.
  uint32_t low_watermark_percent = 90;   // Stop trimming at or below this percentage, 1..high_watermark_percent-1.
  // Minimum interval between requests to flush cold deletions in one bucket. Zero allows every visit.
  uint32_t delete_flush_interval_ms = 30000;
};

struct EvictionStats {
  uint64_t rounds = 0;           // Background rounds started since this KiteCache opened, across all grants.
  uint64_t buckets_visited = 0;  // Visits to open local databases, including visits finding no work.
  uint64_t expired_keys = 0;     // Expired entries removed from the policy index.
  uint64_t evicted_keys = 0;     // Live keys evicted in LRU order across local buckets.
  uint64_t pressure_puts = 0;    // Puts sent to the worker for capacity checks and possible reclamation.
  uint64_t compactions = 0;      // Successful RocksDB compaction jobs across both column families and all grants.
  uint64_t bucket_rebuilds = 0;  // Empty heads published after confirmed data loss, excluding requested clean starts.
  uint64_t failures = 0;         // Failed maintenance visits and storage errors on pressure writes.
};

// Local writer settings. The shard controller runs the House Cleaner independently of KV eviction.
struct HouseCleanerOptions {
  uint32_t interval_ms = 300000;       // Target delay between periodic file scans of a bucket, in ms. At least one.
  uint32_t takeover_delay_ms = 10000;  // First follow-up after activation, in ms. At least one.
  uint32_t buckets_per_round = 4;      // Maximum background bucket pages per controller round. At least one.
  uint32_t page_size = 64;             // Name bindings per page, 1..256.
  uint32_t unlink_concurrency = KYTESTORE_BLOB_DEFAULT_UNLINK_CONCURRENCY;  // Unopened bucket unlinks, 1..64.
};

struct HouseCleanerStats {
  uint64_t scans = 0;     // Bucket scans started, including takeover scans and retries from the beginning.
  uint64_t pages = 0;     // Successfully processed pages, including empty checks.
  uint64_t unlinked = 0;  // Confirmed name removals, even on partially failed pages. Physical GC is asynchronous.
  uint64_t failures = 0;  // Interrupted bucket scans. A retry never reuses the failed page's snapshot.
};

struct KiteCacheOptions {
  uint64_t capacity_bytes = 0;  // Maximum live key + value bytes. Split evenly, remainder to lowest bucket IDs.
  uint16_t shard_count = 0;     // Required immutable shard count, 1 through 65,535.
  uint32_t bucket_count = 0;    // Required immutable number of independently managed buckets.
  uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID;  // One cache per namespace. Zero selects ID 1.
  // Membership and peer limits. lease_ms also sets the shard lease (default 9 s, local cutoff at 8 s).
  PeerOptions peer{};
  uint32_t wait_ms = 30000;  // Budget for waiting for a concurrent initializer, in milliseconds.
  RecoveryPolicy recovery_policy = RecoveryPolicy::kBestEffort;  // Per opener, independent of the shared geometry.
  // Only Data CF SSTs and BlobDB files use this layout. Policy SSTs, directories and descriptors use three copies.
  ReplicaType replica_type = ReplicaType::Replica;  // Replica, EcAw (aligned) or EcUaw (unaligned).
  uint16_t replica_count = 0;  // Data copies 1..64. Zero selects one for Replica and is required for EC.
  EcLayout ec{};               // EC stripe geometry, zero selects the Blob SDK defaults. Leave empty for Replica.
  // Local writer settings can change on reopen. They do not change the namespace's capacity.
  uint64_t memtable_bytes = 128ULL << 20;  // Per-CF write buffer target, 64 KiB through 64 GiB.
  // Soft budget shared by MemTables, blocks, indexes and values. At least 4 MiB and twice memtable_bytes.
  // Pinned entries and in-flight writes can exceed the budget. Process and transport overhead are separate.
  uint64_t max_memory_bytes = 512ULL << 20;
  uint64_t sst_bytes = 128ULL << 20;  // SST and separated value file target in bytes, 64 KiB through 64 GiB.
  uint32_t num_levels = 4;            // Total LSM levels including L0, 2..16. A reopen must cover all populated levels.
  Compression compression = Compression::kSnappy;  // Codec for new SST blocks and separated values.
  // Separate values at or above this size in bytes on flush. Zero keeps new values inline.
  uint64_t blob_threshold_bytes = 16ULL << 10;
  // Only the active writer runs RocksDB. Compaction uses the writer's CPU and streams directly
  // between Blobs without a local database directory. Deletion-heavy SSTs can trigger earlier.
  uint32_t l0_file_trigger = 8;         // RocksDB L0 compaction threshold per column family, 1..65535 files.
  uint32_t compaction_threads = 2;      // Concurrent compaction jobs across all buckets on this writer, 1..128.
  EvictionOptions eviction{};           // Local writer maintenance, independent of the namespace descriptor.
  HouseCleanerOptions house_cleaner{};  // Reclaim unreachable remote files, independent of TTL and capacity.
};
// Estimated current occupancy of a single bucket. All sizes are in bytes.
struct BucketUsage {
  uint64_t user_written_bytes = 0;  // Live user key and value bytes, excluding engine overhead and old versions.
  uint64_t logical_bytes = 0;       // Data retained by the bucket's Blobs, counted once before replication.
  uint64_t physical_bytes = 0;      // Occupied storage for those Blobs, including redundancy and allocation overhead.
};

struct BucketMove {
  uint32_t bucket_id;   // Zero-based ID within this namespace.
  uint16_t from_shard;  // Expected assigned role, independent of temporary failover.
  uint16_t to_shard;    // Desired role. The original modulo role removes an override.
};

struct ShardSnapshot {
  uint64_t sdk_id = 0;            // This SDK's RS identity.
  uint16_t shard_id = 0;          // RS-assigned shard, including readers and standby writers.
  uint64_t revision = 0;          // Last locally installed RS assignment revision. Membership can change independently.
  uint64_t fence = 0;             // Nonzero only for an active local shard grant. Changes on reactivation.
  std::vector<uint32_t> buckets;  // Entire sorted local serving set. Empty while a handoff is in progress.
};

class KiteCache {
 public:
  KiteCache();
  ~KiteCache();
  KiteCache(const KiteCache&) = delete;
  KiteCache& operator=(const KiteCache&) = delete;
  // The caller owns sdk through Close. Serialize Initialize/Close with all uses of this instance.
  // Initialize registers the peer and loads routes. An elected writer restores its private store here.
  // Standby writers join successfully and return BUSY for KV requests until background takeover completes.
  Status Initialize(const Sdk& sdk, const KiteCacheOptions&);
  void Close();
  PeerInfo Info() const;
  BlobId DescriptorId() const;
  // Explicit membership query to RS. Reports shard writers independently of KiteCache placement.
  // Use LocalShard for the effective set on this SDK. Normal reads use the background snapshot.
  Status Topology(TopologySnapshot&) const;
  // Local routing hint including placement overrides and temporary takeover. It grants no write access.
  // A missing route returns UNAVAILABLE. Errors preserve sdk_id. No synchronous RS or MS lookup.
  Status BucketOwner(uint32_t bucket_id, uint64_t& sdk_id) const;
  // Stable FNV-1a over binary key bytes, modulo bucket_count. Zero count returns UINT32_MAX.
  static uint32_t BucketForKey(std::string_view key, uint32_t bucket_count);
  // Local snapshot only. The same grant protects every listed bucket.
  Status LocalShard(ShardSnapshot&) const;
  // Change up to 1024 assignments atomically. Initially bucket i is assigned to shard i % shard_count.
  // Retry with the same request ID, revision and set of moves after an ambiguous reply. Successful
  // submission advances the desired RS revision. SDKs converge asynchronously and may return BUSY.
  Status ReassignBuckets(uint64_t expected_revision, std::string_view request_id,
                         const std::vector<BucketMove>& changes, uint64_t& committed_revision) const;
  // Process-local counters. Readers and standbys that have never owned a bucket report zero.
  Status GetEvictionStats(EvictionStats& stats) const;
  Status GetHouseCleanerStats(HouseCleanerStats& stats) const;
  // Zero-based ID. Queries the active owner, forwarding once for a nonlocal bucket. Errors preserve usage.
  // User bytes include unflushed writes and exclude expired entries. Storage estimates cover the last
  // published directory and its live files, excluding temporary outputs and objects awaiting reclamation.
  Status GetBucketUsage(uint32_t bucket_id, BucketUsage& usage) const;
  // An active writer accepts any binary key. Local calls run directly. Other calls go one peer hop
  // to the bucket owner. Each remote request uses 37 bytes plus the key and Put value. The Get
  // reply is the raw value. Configure peer.max_message_bytes consistently across the instance.
  // TTL starts at the owner in milliseconds, zero means no expiration. Get returns NOT_FOUND on miss.
  // Output arguments change only on success.
  // A Put that may exceed capacity waits for the owner's worker to reclaim space before committing.
  // Owner calls check the local grant. Cold reads fetch remote blocks. A successful mutation can be lost before Flush.
  // Read-only Get and Exist forward to the elected owner. A stale route can return UNAVAILABLE.
  // A route rejection before execution permits one retry on a changed route. Handoffs may still
  // return BUSY or CONFLICT. A lost mutation reply returns OUTCOME_UNKNOWN and is never replayed.
  Status Put(std::string_view key, std::string_view value, uint64_t ttl_ms = 0) const;
  Status Get(std::string_view key, std::string& value) const;
  Status Delete(std::string_view key) const;
  Status Exist(std::string_view key, bool& found) const;
  Status Touch(std::string_view key, uint64_t ttl_ms) const;
  // Wait for remote publication of preceding local batches across all owned buckets. Each head commits
  // independently. Forwarded writes must be flushed on their owner. Close attempts a final local flush
  // without reporting errors.
  Status Flush() const;

 private:
  struct Instance;
  std::unique_ptr<Instance> instance_;  // Set only after descriptor verification and peer registration.
};
}  // namespace kytestore::kitecache
