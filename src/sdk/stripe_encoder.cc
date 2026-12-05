#include "stripe_encoder.h"

#include <array>
#include <stdexcept>

#ifdef KYTE_HAVE_ISAL
#include <erasure_code.h>
#endif

#include "kyte/protocol/rs_field.h"
#include "kyte/protocol/uaw_redo.h"

namespace kytestore::blob {
using kyte::protocol::RsField;
size_t StripeEncoder::TableBytes(EcLayout layout) noexcept {
#ifdef KYTE_HAVE_ISAL
  // ec_init_tables expands each input coefficient into 32 bytes.
  return size_t{32} * layout.data_units * layout.parity_units;
#else
  return 0;
#endif
}

#ifdef KYTE_HAVE_ISAL
void StripeEncoder::PrepareTables(EcLayout layout) {
  const size_t bytes = TableBytes(layout);
  if (table_data_units_ == layout.data_units && tables_.size() == bytes) return;
  // For a validated plan, k + m <= kMaxSlots, so k*m is largest when they are equal.
  constexpr size_t half = kyte::meta::ReadMapInfo::kMaxSlots / 2;
  std::array<uint8_t, half*(kyte::meta::ReadMapInfo::kMaxSlots - half)> coefficients;
  for (size_t row = 0; row < layout.parity_units; ++row)
    for (size_t col = 0; col < layout.data_units; ++col)
      coefficients[row * layout.data_units + col] =
          RsField::Coefficient(layout.data_units, layout.data_units + row, col);
  tables_.resize(bytes);
  ec_init_tables(layout.data_units, layout.parity_units, coefficients.data(), tables_.data());
  table_data_units_ = layout.data_units;
}
#endif

void StripeEncoder::EncodeParity(EcLayout layout, std::string_view cached, std::string_view input,
                                 std::span<uint8_t*> parity) {
  const size_t k = layout.data_units, packet = layout.stripe_size_bytes / k;
#ifdef KYTE_HAVE_ISAL
  PrepareTables(layout);
  constexpr auto slots = kyte::meta::ReadMapInfo::kMaxSlots;
  std::array<unsigned char*, slots> outputs;
  auto destinations = [&](size_t offset) {
    for (size_t row = 0; row < parity.size(); ++row) outputs[row] = parity[row] + offset;
    return outputs.data();
  };
  // The ISA-L C API accepts mutable source pointers but only reads their contents.
  auto source = [](const char* p) { return reinterpret_cast<unsigned char*>(const_cast<char*>(p)); };
  if (cached.size() + input.size() == layout.stripe_size_bytes) {
    // At most one column straddles the cached/input boundary. Split all rows there so each input is contiguous.
    std::array<unsigned char*, slots> inputs;
    auto encode = [&](size_t offset, size_t length) {
      for (size_t col = 0; col < k; ++col) {
        const size_t pos = col * packet + offset;
        inputs[col] = source(pos < cached.size() ? cached.data() + pos : input.data() + (pos - cached.size()));
      }
      ec_encode_data(length, k, parity.size(), tables_.data(), inputs.data(), destinations(offset));
    };
    const size_t split = cached.size() % packet;
    if (split) encode(0, split);
    encode(split, packet - split);
    return;
  }
#endif
  // A snapshot is parity over the visible prefix with implicit zeroes after EOF. Accumulate only real bytes.
  auto accumulate = [&](std::string_view bytes, size_t pos) {
    while (!bytes.empty()) {
      const size_t col = pos / packet, offset = pos % packet, length = std::min(bytes.size(), packet - offset);
#ifdef KYTE_HAVE_ISAL
      ec_encode_data_update(length, k, parity.size(), col, tables_.data(), source(bytes.data()), destinations(offset));
#else
      for (size_t row = 0; row < parity.size(); ++row) {
        const auto& table = RsField::Products(RsField::Coefficient(k, k + row, col));
        for (size_t i = 0; i < length; ++i) parity[row][offset + i] ^= table[uint8_t(bytes[i])];
      }
#endif
      pos += length;
      bytes.remove_prefix(length);
    }
  };
  accumulate(cached, 0);
  accumulate(input, cached.size());
}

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
  using Redo = kyte::protocol::UawRedo;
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
  std::array<uint8_t*, kyte::meta::ReadMapInfo::kMaxSlots> storage;
  auto parity = std::span(storage).first(m);
  if (step.full) {
    step.window_start = redo_end;
    // ISA-L overwrites every parity byte. The scalar fallback accumulates with XOR and starts from zero.
#ifdef KYTE_HAVE_ISAL
    step.parity_ = std::make_unique_for_overwrite<char[]>(m * packet);
#else
    step.parity_ = std::make_unique<char[]>(m * packet);
#endif
    for (size_t row = 0; row < m; ++row) {
      auto* dest = step.parity_.get() + row * packet;
      parity[row] = reinterpret_cast<uint8_t*>(dest);
      step.payloads[k + row] = {dest, packet};
    }
    EncodeParity(p.ec, cached, bytes, parity);
    return step;
  }
  // A single-fragment delta always fits an empty window. Subtract its bounded size before comparing stream offsets.
  const bool duplicate =
      cached.size() / packet == (end - 1) / packet &&
      (cached.empty() || redo_end - previous_window <= Redo::WindowLimit(p.ec) - bytes.size() - Redo::kBytes);
  step.window_start = duplicate && !cached.empty() ? previous_window : redo_end;
  step.digest = ExtendDigest(bytes, cached.empty());
  step.redo_.resize(m);
  const size_t body = duplicate ? bytes.size() : std::min(packet, end);
  for (size_t row = 0; row < m; ++row) {
    auto& out = step.redo_[row];
    out.reserve(body + Redo::kBytes);
    if (duplicate)
      out.assign(bytes);
    else
      out.resize(body);
    parity[row] = reinterpret_cast<uint8_t*>(out.data());
  }
  if (!duplicate) EncodeParity(p.ec, cached, bytes, parity);
  for (size_t row = 0; row < m; ++row) {
    auto& out = step.redo_[row];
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
