#pragma once
#include <openssl/evp.h>

#include <memory>
#include <span>

#include "metaserver/types.h"

namespace kytestore::blob {
// One step ends at or before the next stripe boundary. Data spans borrow the
// caller's buffer. Parity/redo and the acknowledged tail belong to the writer.
struct StripeStep {
  StripeStep() = default;
  // Moving a step transfers the buffers backing its parity or redo views.
  StripeStep(const StripeStep&) = delete;
  StripeStep& operator=(const StripeStep&) = delete;
  StripeStep(StripeStep&&) noexcept = default;
  StripeStep& operator=(StripeStep&&) noexcept = default;
  std::vector<std::string_view> payloads;  // Borrowed unit payloads for this write step.
  kyte::meta::Digest digest{};             // Expected logical partial-stripe digest.
  uint64_t window_start = 0;               // Start of the retained redo window.
  bool full = false;                       // This step completes a formal stripe.

 private:
  friend class StripeEncoder;
  std::unique_ptr<char[]> parity_;  // Full-stripe parity rows in ordinal order, retained through RPC completion.
  std::vector<std::string> redo_;   // Partial-stripe records, keyed by redo ordinal, owned through RPC completion.
};
class StripeEncoder {
 public:
  // Bytes a writer reserves for its geometry's expanded coding table.
  static size_t TableBytes(EcLayout layout) noexcept;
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
  void PrepareTables(EcLayout layout);
  void EncodeParity(EcLayout layout, std::string_view cached, std::string_view input, std::span<uint8_t*> parity);
  std::vector<uint8_t> tables_;    // Expanded Cauchy coefficients shared by all writes on this writer.
  uint16_t table_data_units_ = 0;  // Data columns in tables_; its byte count determines the parity row count.
  kyte::meta::Digest ExtendDigest(std::string_view bytes, bool first);
  HashContext accepted_, candidate_, snapshot_;
};
}  // namespace kytestore::blob
