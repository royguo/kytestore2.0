#include "kyte/meta/tail_verification.h"

#include <openssl/sha.h>

#include <algorithm>

#include "kyte/meta/blob_validation.h"
#include "kyte/meta/frozen_quorum.h"
#include "kyte/protocol/uaw_tail.h"

namespace kyte::meta {
Digest TailVerification::Hash(std::string_view bytes) {
  Digest digest{};
  SHA256(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(), digest.data());
  return digest;
}
std::string TailVerification::Parity(std::string_view bytes, uint32_t packet, uint16_t k, uint16_t ordinal) {
  std::string equation(packet, 0);
  for (size_t at = 0; at < bytes.size(); at += packet) {
    const auto part = bytes.substr(at, packet);
    const auto& products = protocol::RsField::Products(protocol::RsField::Coefficient(k, k + ordinal, at / packet));
    for (size_t j = 0; j < part.size(); ++j) equation[j] ^= products[uint8_t(part[j])];
  }
  return equation;
}
Status TailVerification::Verify(const VerifyTailWork& w, const v2::local::IoDeadline& deadline, const Read& read,
                                VerifiedTail& out, Compute compute) {
  const auto& p = w.plan;
  const auto& cut = w.cut;
  const size_t k = p.ec.data_units, formal = k + p.ec.parity_units;
  if (!BlobValidation::ValidEc(p.ec) || p.packet_bytes != p.ec.stripe_size_bytes / k ||
      p.replicas.size() != formal + p.ec.parity_units || cut.protected_end <= cut.parity_prefix ||
      cut.protected_end - cut.parity_prefix >= p.ec.stripe_size_bytes ||
      !protocol::UawRedo::ValidWindow(p.ec, cut.redo_start, cut.redo_end))
    return {KYTESTORE_CORRUPTION, "invalid frozen tail verification extent"};
  const auto length = cut.protected_end - cut.parity_prefix;
  const auto used = (length + p.packet_bytes - 1) / p.packet_bytes;
  std::vector<std::string> pieces(formal);
  std::vector<uint16_t> rows;
  std::vector<Digest> observed(formal);
  for (size_t i = used; i < k; ++i) {
    rows.push_back(i);
    pieces[i].resize(p.packet_bytes);
  }
  const size_t zeros = rows.size();
  std::string verified;
  Status failure{KYTESTORE_UNAVAILABLE, "insufficient frozen tail equations"};
  uint64_t fetched = 0;
  for (const auto& slot : p.replicas) {
    const auto bit = UINT64_C(1) << slot.slot;
    if (!(w.sources & bit) || (slot.role != UnitRole::Data && slot.role != UnitRole::Redo)) continue;
    const bool data = slot.role == UnitRole::Data;
    if (data && slot.ordinal >= used) continue;
    const size_t row = data ? slot.ordinal : k + slot.ordinal;
    const size_t n = data ? std::min<uint64_t>(p.packet_bytes, length - uint64_t(row) * p.packet_bytes)
                          : cut.redo_end - cut.redo_start;
    if (deadline.Expired()) break;
    auto s = read(slot, data ? cut.parity_prefix / k : cut.redo_start, n, pieces[row]);
    if (!s.ok() || pieces[row].size() != (data ? n : p.packet_bytes)) continue;
    observed[row] = Hash(pieces[row]);
    pieces[row].resize(p.packet_bytes, 0);
    fetched |= bit;
    rows.push_back(row);
    if (rows.size() >= k && verified.empty()) {
      failure = compute(
          [&] { return protocol::UawTail::RestoreWithNewest(cut, p.ec, pieces, rows, zeros, deadline, verified); });
      if (!failure.ok() && failure.code != KYTESTORE_CRC_FAILED) return failure;
    }
  }
  if (verified.empty()) return failure;
  return compute([&]() -> Status {
    if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, "frozen tail verification deadline"};
    VerifiedTail proof{w.sources, std::vector<Digest>(formal)};
    for (const auto& slot : p.replicas) {
      const bool data = slot.role == UnitRole::Data;
      if ((!data && slot.role != UnitRole::Redo) || (data && slot.ordinal >= used)) continue;
      const auto row = data ? slot.ordinal : k + slot.ordinal;
      auto& expected = proof.hashes[row];
      expected = data ? Hash(std::string_view(verified).substr(size_t(row) * p.packet_bytes, p.packet_bytes))
                      : Hash(Parity(verified, p.packet_bytes, k, slot.ordinal));
      const uint64_t bit = UINT64_C(1) << slot.slot;
      if (!(fetched & bit) || observed[row] != expected) proof.matching &= ~bit;
    }
    if (!FrozenQuorum::CoversTail(p, cut, proof.matching))
      return {KYTESTORE_UNAVAILABLE, "verified partial tail has insufficient routes for earlier complete stripes"};
    out = std::move(proof);
    return {};
  });
}
}  // namespace kyte::meta
