#pragma once

#include <mutex>

#include "metaserver/store.h"

namespace kyte::meta {
// Group IDs never repeat within an MS cluster. A private Create carries this Group's opaque
// tag so inventory can still establish its origin after the last catalog row is collected.
class CreationAuthority {
 public:
  Status Load(MetadataStore&, const Call&);
  uint64_t Tag(uint64_t cluster_id, uint64_t group) const { return Tag(key_, cluster_id, group); }
  static uint64_t Tag(const CreationKeyRecord&, uint64_t cluster_id, uint64_t group);
  static uint64_t GroupFor(const InventoryUnit&);

 private:
  std::once_flag loaded_;
  CreationKeyRecord key_;
};
}  // namespace kyte::meta
