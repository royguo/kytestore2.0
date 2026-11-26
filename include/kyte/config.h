#pragma once
#include <cstdint>
#include <string>
#include <vector>

#include "kyte/metastore/options.h"
#include "kyte/status.h"
namespace kyte::v2 {
using ControlPlaneOptions = metastore::MetaStoreOptions;
struct DiskOptions {
  std::string id;         // Disk identifier in this configuration.
  std::string directory;  // Local directory used by this disk.
};
struct ChunkServerOptions {
  std::string node_id;  // Stable node identity for registration.
  // One process owns exactly one disk. The vector is retained for source
  // compatibility; configuring zero or multiple disks is rejected.
  std::vector<DiskOptions> disks;    // Storage devices assigned to the node.
  uint64_t minimum_io_bytes = 4096;  // Minimum configured I/O size in bytes.
};
inline Status Validate(const ControlPlaneOptions& options) {
  auto result = options.Validate();
  return result.ok() ? Status{} : Status::InvalidConfig(std::move(result.message));
}
Status Validate(const ChunkServerOptions& options);
}  // namespace kyte::v2
