#pragma once
#include <memory>

namespace kytestore::memory {
// An optional device mapping attached to one stable pool allocation on its owner thread.
struct DmaMapping {
  virtual ~DmaMapping() = default;
};
using DmaMappingSlot = std::shared_ptr<DmaMapping>;
}  // namespace kytestore::memory
