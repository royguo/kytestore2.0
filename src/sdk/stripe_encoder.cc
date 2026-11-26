#include "stripe_encoder.h"

#include <stdexcept>

#include "kyte/protocol/rs_field.h"
#include "kyte/protocol/uaw_redo.h"

namespace kytestore::blob {
using kyte::protocol::RsField;
kyte::meta::Digest StripeEncoder::ExtendDigest(std::string_view bytes, bool first) {
  if (!candidate_) candidate_.reset(EVP_MD_CTX_new());
  if (!snapshot_) snapshot_.reset(EVP_MD_CTX_new());
  if (!candidate_ || !snapshot_) throw std::bad_alloc();
  // An empty cached tail starts a fresh stripe, including after a group rotation.
  const bool initialized = first ? EVP_DigestInit_ex(candidate_.get(), EVP_sha256(), nullptr)
                                 : accepted_ && EVP_MD_CTX_copy_ex(candidate_.get(), accepted_.get());
  kyte::meta::Digest digest{};
  if (!initialized || !EVP_DigestUpdate(candidate_.get(), bytes.data(), bytes.size()) ||
      !EVP_MD_CTX_copy_ex(snapshot_.get(), candidate_.get()) ||
      !EVP_DigestFinal_ex(snapshot_.get(), digest.data(), nullptr))
    throw std::runtime_error("cannot hash UAW tail");
  return digest;
}

StripeStep StripeEncoder::Encode(const kyte::meta::ChunkPlan& p, const kyte::meta::UawProgress* proof,
                                 std::string_view cached, std::string_view bytes, uint64_t previous_window) {
  StripeStep step;
  const size_t k = p.ec.data_units, m = p.ec.parity_units, packet = p.packet_bytes;
  const size_t end = cached.size() + bytes.size();
  step.full = end == p.ec.stripe_size_bytes;
  if (!step.full && !proof) throw std::logic_error("partial stripe lacks UAW progress");
  step.payloads.resize(p.replicas.size());
  for (size_t offset = cached.size(); offset < end;) {
    const auto length = std::min(end - offset, packet - offset % packet);
    step.payloads[offset / packet] = bytes.substr(offset - cached.size(), length);
    offset += length;
  }
  const auto redo_end = proof ? proof->units[k + m].valid_end : 0;
  const bool duplicate =
      !step.full && cached.size() / packet == (end - 1) / packet &&
      (cached.empty() || redo_end - previous_window + bytes.size() + kyte::protocol::UawRedo::kBytes <=
                             2 * packet + kyte::protocol::UawRedo::kBytes);
  step.window_start = duplicate && !cached.empty() ? previous_window : redo_end;
  if (!step.full) step.digest = ExtendDigest(bytes, cached.empty());
  step.protection.resize(m);
  for (size_t row = 0; row < m; ++row) {
    auto& out = step.protection[row];
    using Redo = kyte::protocol::UawRedo;
    if (!step.full) out.reserve((duplicate ? bytes.size() : std::min(packet, end)) + Redo::kBytes);
    if (duplicate)
      out.assign(bytes);
    else {
      out.resize(std::min(packet, end));
      auto accumulate = [&](std::string_view source, size_t pos) {
        while (!source.empty()) {
          const auto in_packet = pos % packet;
          const auto n = std::min(source.size(), packet - in_packet);
          auto& table = RsField::Products(RsField::Coefficient(k, k + row, pos / packet));
          for (size_t j = 0; j < n; ++j) out[in_packet + j] ^= table[uint8_t(source[j])];
          pos += n;
          source.remove_prefix(n);
        }
      };
      accumulate(cached, 0);
      accumulate(bytes, cached.size());
    }
    if (step.full) {
      step.payloads[k + row] = out;
      continue;
    }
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
    step.payloads[k + m + row] = out;
  }
  return step;
}
}  // namespace kytestore::blob
