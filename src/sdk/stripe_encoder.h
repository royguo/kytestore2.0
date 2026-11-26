#pragma once
#include "kyte/meta/types.h"

namespace kytestore::blob {
// One step ends at or before the next stripe boundary. Data spans borrow the
// caller's buffer. Parity/redo and the acknowledged tail belong to the writer.
struct StripeStep {
  std::vector<std::string_view> data;
  std::vector<std::string> protection;
  kyte::meta::Digest digest{};
  uint64_t window_start = 0;
  bool full = false;
};
class StripeEncoder {
 public:
  static StripeStep Encode(const kyte::meta::ChunkPlan&, const kyte::meta::UawProgress*, std::string_view cached,
                           std::string_view input, uint64_t previous_window);
};
}  // namespace kytestore::blob
