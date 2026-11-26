#pragma once
#include <span>
#include <vector>

#include "kyte/protocol/rs_field.h"

namespace kyte::protocol {
// One reconstruction row of the systematic Cauchy matrix for the supplied geometry.
class RsDecoder {
 public:
  bool Prepare(size_t data, size_t parity, std::span<const uint16_t> sources, uint16_t target);
  void Accumulate(size_t source, const uint8_t* input, uint8_t* output, size_t bytes) const {
    const auto& products = RsField::Products(coefficients_[source]);
    for (size_t i = 0; i < bytes; ++i) output[i] ^= products[input[i]];
  }

 private:
  std::vector<uint8_t> coefficients_;
};
}  // namespace kyte::protocol
