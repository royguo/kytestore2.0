#include "stripe_encoder.h"
#include "kyte/protocol/uaw_redo.h"
#include "kyte/protocol/rs_field.h"
#include <openssl/evp.h>
#include <stdexcept>

namespace kytestore::blob {
using kyte::protocol::RsField;
StripeStep StripeEncoder::Encode(const kyte::meta::ChunkPlan& p, const kyte::meta::UawProgress* proof,
                                 std::string_view cached, std::string_view bytes, uint64_t previous_window) {
  StripeStep step;
  const size_t k = p.ec.data_units, m = p.ec.parity_units, packet = p.packet_bytes;
  const size_t end = cached.size() + bytes.size();
  step.full = end == p.ec.stripe_size_bytes;
  if (!step.full && !proof) throw std::logic_error("partial stripe lacks UAW progress");
  step.data.resize(k);
  for (size_t offset = cached.size(); offset < end;) {
    const auto length = std::min(end - offset, packet - offset % packet);
    step.data[offset / packet] = bytes.substr(offset - cached.size(), length);
    offset += length;
  }
  const auto redo_end = proof ? proof->units[k + m].valid_end : 0;
  const bool duplicate =
      !step.full && cached.size() / packet == (end - 1) / packet &&
      (cached.empty() || redo_end - previous_window + bytes.size() + kyte::protocol::UawRedo::kBytes <=
                             2 * packet + kyte::protocol::UawRedo::kBytes);
  step.window_start = duplicate && !cached.empty() ? previous_window : redo_end;
  if (!step.full) {
    auto* raw = EVP_MD_CTX_new();
    if (!raw) throw std::bad_alloc();
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> hash(raw, EVP_MD_CTX_free);
    if (!EVP_DigestInit_ex(raw, EVP_sha256(), nullptr) || !EVP_DigestUpdate(raw, cached.data(), cached.size()) ||
        !EVP_DigestUpdate(raw, bytes.data(), bytes.size()) || !EVP_DigestFinal_ex(raw, step.digest.data(), nullptr))
      throw std::runtime_error("cannot hash UAW tail");
  }
  step.protection.resize(m);
  for (size_t row = 0; row < m; ++row) {
    auto& out = step.protection[row];
    if (duplicate)
      out.assign(bytes);
    else {
      out.resize(std::min(packet, end));
      auto accumulate = [&](std::string_view source, size_t pos) {
        while (!source.empty()) {
          const auto n = std::min(source.size(), packet - pos % packet);
          auto& table = RsField::Products(RsField::Coefficient(k, k + row, pos / packet));
          for (size_t j = 0; j < n; ++j) out[pos % packet + j] ^= table[uint8_t(source[j])];
          pos += n;
          source.remove_prefix(n);
        }
      };
      accumulate(cached, 0);
      accumulate(bytes, cached.size());
    }
    if (step.full) continue;
    using Redo = kyte::protocol::UawRedo;
    Redo record{duplicate ? Redo::Kind::Delta : Redo::Kind::Snapshot,
                p.ec,
                uint16_t(row),
                p.key.chunk_id,
                p.key.placement_revision,
                p.writer_epoch,
                proof->version + 1,
                proof->parity_prefix,
                uint32_t(duplicate ? cached.size() : 0),
                uint32_t(end),
                uint32_t(out.size()),
                redo_end,
                step.window_start,
                step.digest};
    record.AppendTo(out);
  }
  return step;
}
}  // namespace kytestore::blob
