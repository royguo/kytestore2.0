#pragma once
#include "kytestore/cpp/sdk.h"

namespace kytestore::kitecache {
// Only user data SSTs and BlobDB files use caller-selected protection. The descriptor, bucket
// directories and policy indexes use the same fixed layout even when user data uses EC.
inline constexpr uint16_t kControlReplicas = 3;
inline constexpr uint16_t kDefaultDataReplicas = 1;
inline BlobCreateOptions ControlOptions(uint16_t namespace_id) {
  BlobCreateOptions options{};
  options.namespace_id = namespace_id;
  options.replica_type = ReplicaType::Replica;
  options.replica_count = kControlReplicas;
  return options;
}
}  // namespace kytestore::kitecache
