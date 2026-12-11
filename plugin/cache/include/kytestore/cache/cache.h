#pragma once
#include <memory>

#include "kytestore/cpp/peer.h"
namespace kytestore::cache {
struct Options {
  std::string directory;        // Logical instance path inside the business namespace.
  uint64_t capacity_bytes = 0;  // Required total cache capacity across all buckets, in bytes.
  uint16_t shard_count = 0;     // Required immutable shard count, 1 through 65,535.
  uint32_t bucket_count = 0;    // Required immutable number of independently managed buckets.
  uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID;  // Business namespace, zero also selects default.
  PeerOptions peer{};        // Reachable address, read-only role and local peer-network limits.
  uint32_t wait_ms = 30000;  // Budget for waiting for a concurrent initializer, in milliseconds.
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
  // Reserved data-plane operations return UNSUPPORTED on an open instance and CLOSED otherwise.
  Status Put(std::string_view key, std::string_view value, uint64_t ttl_ms = 0) const;
  Status Get(std::string_view key, std::string& value) const;
  Status Delete(std::string_view key) const;
  Status Exist(std::string_view key, bool& found) const;
  Status Touch(std::string_view key, uint64_t ttl_ms) const;

 private:
  struct Instance;
  std::unique_ptr<Instance> instance_;  // Set only after descriptor verification and peer registration.
};
}  // namespace kytestore::cache
