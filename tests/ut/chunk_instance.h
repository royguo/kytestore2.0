#pragma once

#include <cassert>

#include "kytestore/client/types.h"

namespace kytestore::tests {
template <class Store>
uint64_t ObservedUid(Store& store, uint64_t id) {
  client::ChunkInfo info;
  const auto result = store.GetInfo(id, info);
  assert(result.ok() && info.unique_id);
  return info.unique_id;
}
}  // namespace kytestore::tests
