#pragma once
#include "kytestore/cache/cache.h"

namespace kytestore::cache {
class Directory {
 public:
  static Status Scope(const Options&, TopologyScope&);
  Directory(const Sdk& sdk, const TopologyScope& scope, const Options& options);
  Status Open(BlobId&) const;

 private:
  Status Verify(BlobId) const;
  Status Write(const std::string& name, BlobId&) const;
  Status InitializeGrant(const kytestore_lease_state_t&, BlobId&) const;
  void Collect(uint64_t fence, BlobId head) const;
  const Sdk& sdk_;              // Borrowed installed Blob SDK, used for durable metadata and descriptor IO.
  const TopologyScope& scope_;  // Canonical group shared by MS and RS.
  const Options& options_;      // Requested immutable geometry and local open mode.
  std::string prefix_;          // Private Blob names for exactly this instance, ending with a separator.
  std::string descriptor_;      // Exact canonical on-disk schema and requested configuration.
};
}  // namespace kytestore::cache
