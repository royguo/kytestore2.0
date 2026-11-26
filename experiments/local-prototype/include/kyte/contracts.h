#pragma once
#include <cstdint>
#include <string>
#include <vector>

namespace kyte::v2 {
constexpr uint64_t kPageSize = 4096;
enum class ProtectionKind { kReplication, kReedSolomon };
struct Protection {
  ProtectionKind kind;
  uint16_t data;
  uint16_t parity;
  static Protection Replicas(uint16_t n) {
    return {ProtectionKind::kReplication, 1, n > 0 ? static_cast<uint16_t>(n - 1) : uint16_t(0)};
  }
  static Protection Ec(uint16_t k, uint16_t m) { return {ProtectionKind::kReedSolomon, k, m}; }
  void Validate() const;
  uint64_t PhysicalBytes(uint64_t logical_bytes) const;
};
struct Disk {
  std::string id;
  std::string path;
};
struct FragmentRef {
  std::string disk_id;
  std::string id;
  uint64_t bytes;
};
// Distributed descriptor is separate from the local file reference. Wire format
// and receipt authentication remain to be designed; do not persist raw C++ structs.
struct ShardDescriptor {
  std::string node_id;
  uint16_t shard_index;
  uint64_t placement_epoch;
  std::string checksum_algorithm;
  std::vector<uint8_t> checksum;
  FragmentRef local;
};
struct WriteOptions {
  Protection protection;
  std::string request_id;
  uint64_t expected_generation;
};
struct Extent {
  uint64_t offset;
  uint64_t bytes;
  uint64_t generation;
  Protection protection;
  std::vector<ShardDescriptor> fragments;
  std::string codec;
  uint32_t codec_version;
  uint64_t placement_epoch;
};
struct ChunkView {
  std::string id;
  uint64_t capacity;
  uint64_t generation;
  std::vector<Extent> extents;
};
struct Node {
  std::string id;
  std::string endpoint;
  std::string failure_domain;
  std::vector<Disk> disks;
};
struct Topology {
  uint64_t epoch;
  std::vector<Node> nodes;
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
