#include "kyte/protocol/rs_codec.h"

#include <algorithm>

namespace kyte::protocol {
bool RsDecoder::Prepare(size_t data, size_t parity, std::span<const uint16_t> sources, uint16_t target) {
  coefficients_.clear();
  if (!data || !parity || data + parity > 255 || sources.size() != data || target >= data + parity) return false;
  std::vector<std::vector<uint8_t>> matrix(data, std::vector<uint8_t>(2 * data));
  for (size_t i = 0; i < data; ++i) {
    if (sources[i] >= data + parity) return false;
    for (size_t j = 0; j < data; ++j) matrix[i][j] = RsField::Coefficient(data, sources[i], j);
    matrix[i][data + i] = 1;
  }
  for (size_t column = 0; column < data; ++column) {
    auto pivot = column;
    while (pivot < data && !matrix[pivot][column]) ++pivot;
    if (pivot == data) return false;
    std::swap(matrix[column], matrix[pivot]);
    const auto inverse = RsField::Inverse(matrix[column][column]);
    for (auto& value : matrix[column]) value = RsField::Multiply(value, inverse);
    for (size_t i = 0; i < data; ++i) {
      if (i == column) continue;
      const auto factor = matrix[i][column];
      for (size_t j = 0; j < 2 * data; ++j) matrix[i][j] ^= RsField::Multiply(factor, matrix[column][j]);
    }
  }
  coefficients_.resize(data);
  for (size_t i = 0; i < data; ++i) {
    uint8_t factor = 0;
    for (size_t j = 0; j < data; ++j)
      factor ^= RsField::Multiply(RsField::Coefficient(data, target, j), matrix[j][data + i]);
    coefficients_[i] = factor;
  }
  return true;
}
}  // namespace kyte::protocol
