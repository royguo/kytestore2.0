#pragma once

#include "metaserver/store.h"

namespace kyte::metastore::fdb {
struct GroupParts {
  std::string body;      // Stable Group metadata using the catalog row codec.
  std::string evidence;  // Versioned donor mask and shared decision revisions, checksummed against the Group key.
  static GroupParts Encode(uint64_t cluster_id, std::string_view key, kyte::meta::GroupRecord group);
  kyte::meta::StoreRow Decode(uint64_t cluster_id, std::string_view key) const;
};
}  // namespace kyte::metastore::fdb
