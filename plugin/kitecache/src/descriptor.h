#pragma once
#include "kytestore/kitecache/kitecache.h"

namespace kytestore::kitecache {
class Descriptor {
 public:
  static Status Prepare(KiteCacheOptions&, TopologyScope&);
  Descriptor(const Sdk& sdk, const TopologyScope& scope, const KiteCacheOptions& options);
  Status Open(BlobId&) const;

 private:
  Status Verify(BlobId) const;
  Status Write(const std::string& name, BlobId&) const;
  Status InitializeGrant(const kytestore_lease_state_t&, BlobId&) const;
  void Collect(uint64_t fence, BlobId head) const;
  const Sdk& sdk_;                   // Borrowed installed Blob SDK, used for durable metadata and descriptor IO.
  const TopologyScope& scope_;       // Fixed KiteCache group within the business namespace.
  const KiteCacheOptions& options_;  // Requested immutable geometry and local open mode.
  static constexpr std::string_view kPrefix = "__kitecache/descriptor/";
  std::string descriptor_;  // Exact canonical on-disk schema and requested configuration.
};
}  // namespace kytestore::kitecache
