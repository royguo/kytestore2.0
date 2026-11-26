#include "kyte/protocol/uaw_tail.h"

#include <openssl/sha.h>

#include <cstring>

#include "kyte/meta/blob_validation.h"

namespace kyte::protocol {
meta::Status UawTail::RestoreWithNewest(const meta::ReadTail& cut, kytestore::EcLayout ec,
                                        std::span<const std::string> pieces, std::span<const uint16_t> rows,
                                        size_t zero_rows, const v2::local::IoDeadline& deadline,
                                        std::string& verified) {
  constexpr auto limit = meta::ReadMapInfo::kMaxSlots;
  if (pieces.size() > limit || rows.size() > pieces.size() || rows.size() < ec.data_units || zero_rows >= ec.data_units)
    return {KYTESTORE_CORRUPTION, "invalid UAW source set"};
  std::array<uint8_t, limit> mask{};
  for (auto row : rows) {
    if (row >= pieces.size() || mask[row]) return {KYTESTORE_CORRUPTION, "invalid UAW source row"};
    mask[row] = 1;
  }
  mask.fill(0);
  for (auto row : rows.first(zero_rows)) mask[row] = 1;
  mask[rows.back()] = 1;
  const size_t choose = ec.data_units - zero_rows - 1;
  const auto previous = rows.subspan(zero_rows, rows.size() - zero_rows - 1);
  std::array<size_t, limit> indices{};
  for (size_t i = 0; i < choose; ++i) indices[i] = i;
  kytestore_status_t evidence = KYTESTORE_OK;
  for (;;) {
    if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "UAW verification deadline", evidence};
    for (size_t i = 0; i < choose; ++i) mask[previous[indices[i]]] = 1;
    auto status = Restore(cut, ec, pieces, std::span(mask).first(pieces.size()), verified);
    if (status.code != KYTESTORE_OK && status.code != KYTESTORE_CRC_FAILED) return status;
    if (status.code == KYTESTORE_CRC_FAILED) evidence = status.code;
    if (deadline.Expired()) {
      verified.clear();
      return {KYTESTORE_DEADLINE_EXCEEDED, "UAW verification deadline", evidence};
    }
    if (status.ok()) return status;
    for (size_t i = 0; i < choose; ++i) mask[previous[indices[i]]] = 0;
    size_t pos = choose;
    while (pos && indices[pos - 1] == previous.size() - choose + pos - 1) --pos;
    if (!pos) return status;
    ++indices[pos - 1];
    for (size_t i = pos; i < choose; ++i) indices[i] = indices[i - 1] + 1;
  }
}

meta::Status UawTail::Restore(const meta::ReadTail& cut, kytestore::EcLayout ec, std::span<const std::string> pieces,
                              std::span<const uint8_t> available, std::string& verified) {
  const size_t data = ec.data_units, parity = ec.parity_units;
  if (!meta::BlobValidation::ValidEc(ec) || cut.protected_end <= cut.parity_prefix ||
      cut.protected_end - cut.parity_prefix >= ec.stripe_size_bytes || pieces.size() != data + parity ||
      available.size() != pieces.size())
    return {KYTESTORE_CORRUPTION, "invalid protected stripe"};
  const auto length = cut.protected_end - cut.parity_prefix;
  const size_t packet = ec.stripe_size_bytes / data;
  for (size_t i = 0; i < pieces.size(); ++i)
    if (available[i] && pieces[i].size() != packet) return {KYTESTORE_CORRUPTION, "incomplete decoding equation"};
  std::vector<uint16_t> rows;
  for (size_t i = 0; i < pieces.size() && rows.size() < data; ++i)
    if (available[i]) rows.push_back(uint16_t(i));
  if (rows.size() != data) return {KYTESTORE_UNAVAILABLE, "insufficient valid UAW sources"};
  std::string bytes(length, 0);
  for (size_t i = 0; i < data && i * packet < length; ++i) {
    const auto n = std::min<uint64_t>(packet, length - i * packet);
    auto* dest = reinterpret_cast<uint8_t*>(bytes.data() + i * packet);
    if (available[i])
      std::memcpy(dest, pieces[i].data(), n);
    else {
      kyte::protocol::RsDecoder codec;
      if (!codec.Prepare(data, parity, rows, uint16_t(i))) return {KYTESTORE_CORRUPTION, "invalid UAW decoding rows"};
      for (size_t j = 0; j < data; ++j)
        codec.Accumulate(j, reinterpret_cast<const uint8_t*>(pieces[rows[j]].data()), dest, n);
    }
  }
  meta::Digest digest{};
  if (!SHA256(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), digest.data()))
    return {KYTESTORE_INTERNAL, "cannot hash the reconstructed tail"};
  if (digest != cut.digest) return {KYTESTORE_CRC_FAILED, "reconstructed UAW tail digest differs from MS decision"};
  verified = std::move(bytes);
  return {};
}
}  // namespace kyte::protocol
