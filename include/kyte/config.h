#pragma once
#include "kyte/status.h"
#include <cstdint>
#include <string>
#include <vector>
namespace kyte::v2 {
struct ControlPlaneOptions {
  std::string foundationdb_cluster_file;
  std::string key_prefix;
};
struct DiskOptions { std::string id; std::string directory; };
struct ChunkServerOptions {
  std::string node_id;
  // One process owns exactly one disk. The vector is retained for source
  // compatibility; configuring zero or multiple disks is rejected.
  std::vector<DiskOptions> disks;
  uint64_t minimum_io_bytes = 4096;
};
Status Validate(const ControlPlaneOptions& options);
Status Validate(const ChunkServerOptions& options);
}
