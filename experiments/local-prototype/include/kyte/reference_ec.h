#pragma once
#include "kyte/contracts.h"
namespace kyte::v2 {
struct EcShard {
  uint16_t index;
  std::vector<uint8_t> bytes;
};
// Correctness reference, not SIMD/production codec. Systematic Cauchy RS over
// GF(256), polynomial 0x11d; codec identity "cauchy-gf256-11d", version 1.
// Callers must authenticate/checksum shards BEFORE decoding. Erasures only.
std::vector<EcShard> EncodeReferenceEc(const Protection& policy, const std::vector<uint8_t>& input);
std::vector<uint8_t> DecodeReferenceEc(const Protection& policy, uint64_t logical_bytes,
                                       const std::vector<EcShard>& available);
}  // namespace kyte::v2
