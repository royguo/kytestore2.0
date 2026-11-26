#pragma once
#include <openssl/evp.h>

#include <memory>

#include "kyte/meta/types.h"

namespace kytestore::blob {
// One step ends at or before the next stripe boundary. Data spans borrow the
// caller's buffer. Parity/redo and the acknowledged tail belong to the writer.
struct StripeStep {
  StripeStep() = default;
  // Payload views into the protection vector travel with its storage.
  StripeStep(const StripeStep&) = delete;
  StripeStep& operator=(const StripeStep&) = delete;
  StripeStep(StripeStep&&) noexcept = default;
  StripeStep& operator=(StripeStep&&) noexcept = default;
  std::vector<std::string_view> payloads;
  std::vector<std::string> protection;
  kyte::meta::Digest digest{};
  uint64_t window_start = 0;
  bool full = false;
};
class StripeEncoder {
 public:
  StripeStep Encode(const kyte::meta::ChunkPlan&, const kyte::meta::UawProgress*, std::string_view cached,
                    std::string_view input, uint64_t previous_window);
  // A handle serializes appends. Only an acknowledged partial stripe advances its hash.
  void Acknowledge(const StripeStep& step) noexcept {
    if (!step.full) accepted_.swap(candidate_);
  }

 private:
  struct FreeContext {
    void operator()(EVP_MD_CTX* ctx) const noexcept { EVP_MD_CTX_free(ctx); }
  };
  using HashContext = std::unique_ptr<EVP_MD_CTX, FreeContext>;
  kyte::meta::Digest ExtendDigest(std::string_view bytes, bool first);
  HashContext accepted_, candidate_, snapshot_;
};
}  // namespace kytestore::blob
