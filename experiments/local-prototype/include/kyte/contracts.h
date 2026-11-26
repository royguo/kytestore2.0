#pragma once
#include <cstdint>
#include <string>
#include <vector>

namespace kyte::v2 {
constexpr uint64_t kPageSize = 4096;
enum class ProtectionKind { kReplication, kReedSolomon };
struct Protection {
  ProtectionKind kind;  // Protection scheme used for this extent.
  uint16_t data;        // Number of independent data shards.
  uint16_t parity;      // Number of parity shards or additional copies.
  static Protection Replicas(uint16_t n) {
    return {ProtectionKind::kReplication, 1, n > 0 ? static_cast<uint16_t>(n - 1) : uint16_t(0)};
  }
  static Protection Ec(uint16_t k, uint16_t m) { return {ProtectionKind::kReedSolomon, k, m}; }
  void Validate() const;
  uint64_t PhysicalBytes(uint64_t logical_bytes) const;
};
struct Disk {
  std::string id;    // Node-local disk identifier.
  std::string path;  // Directory used to store fragments.
};
struct FragmentRef {
  std::string disk_id;  // Disk holding this fragment.
  std::string id;       // Object name within that disk.
  uint64_t bytes;       // Length of the stored fragment in bytes.
};
// Distributed descriptor is separate from the local file reference. Wire format
// and receipt authentication remain to be designed; do not persist raw C++ structs.
struct ShardDescriptor {
  std::string node_id;             // Node serving the fragment.
  uint16_t shard_index;            // Row in the replica or EC set.
  uint64_t placement_epoch;        // Topology revision used for placement.
  std::string checksum_algorithm;  // Algorithm used to verify the stored fragment.
  std::vector<uint8_t> checksum;   // Expected checksum in the algorithm's binary representation.
  FragmentRef local;               // Disk-local location and byte length.
};
struct WriteOptions {
  Protection protection;         // Redundancy requested for this write.
  std::string request_id;        // Identity used to recognize a repeated publication.
  uint64_t expected_generation;  // Chunk generation on which this update depends.
};
struct Extent {
  uint64_t offset;                         // Start in the logical Chunk in bytes.
  uint64_t bytes;                          // Logical extent length in bytes.
  uint64_t generation;                     // Chunk version that installed this extent.
  Protection protection;                   // Shard arrangement for this extent.
  std::vector<ShardDescriptor> fragments;  // Physical sources in the installed placement.
  std::string codec;                       // Encoding needed to decode the shards.
  uint32_t codec_version;                  // Revision of that encoding.
  uint64_t placement_epoch;                // Topology snapshot used for the shards.
};
struct ChunkView {
  std::string id;               // Logical Chunk identifier.
  uint64_t capacity;            // Size of its byte address space.
  uint64_t generation;          // Version used for conditional publication.
  std::vector<Extent> extents;  // Logical ranges and their backing shards.
};
struct Node {
  std::string id;              // Stable node identifier.
  std::string endpoint;        // Address clients use to reach the node.
  std::string failure_domain;  // Placement domain used to separate failures.
  std::vector<Disk> disks;     // Storage devices belonging to this node.
};
struct Topology {
  uint64_t epoch;           // Topology revision shared by the listed nodes.
  std::vector<Node> nodes;  // Nodes advertised by the snapshot.
};
// Contracts only. FDB implementations and distributed SDK are not implemented.
class RootServer {
 public:
  virtual ~RootServer() = default;
  virtual Topology Snapshot() = 0;
};
class MetaServer {
 public:
  virtual ~MetaServer() = default;
  virtual ChunkView Get(const std::string& chunk_id) = 0;
  // Atomic compare-and-publish; receipt persistence precedes publication.
  virtual void Publish(const std::string& chunk_id, uint64_t expected_generation, const std::string& request_id,
                       const std::vector<Extent>& replacement) = 0;
};
class ChunkSdk {
 public:
  virtual ~ChunkSdk() = default;
  virtual void Write(const std::string& chunk, uint64_t offset, const std::vector<uint8_t>& bytes,
                     const WriteOptions& options) = 0;
  virtual std::vector<uint8_t> Read(const std::string& chunk, uint64_t offset, uint64_t size) = 0;
};
void ValidateRange(uint64_t capacity, uint64_t offset, uint64_t length);
}  // namespace kyte::v2
