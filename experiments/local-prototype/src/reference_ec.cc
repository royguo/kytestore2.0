#include "kyte/reference_ec.h"

#include <algorithm>
#include <stdexcept>
namespace kyte::v2 {
static uint8_t Multiply(uint8_t a, uint8_t b) {
  uint8_t value = 0;
  while (b) {
    if (b & 1) value ^= a;
    const bool high = (a & 128) != 0;
    a <<= 1;
    if (high) a ^= 0x1d;
    b >>= 1;
  }
  return value;
}
static uint8_t Inverse(uint8_t a) {
  if (!a) throw std::invalid_argument("zero inverse");
  uint8_t result = 1;
  unsigned exponent = 254;
  while (exponent) {
    if (exponent & 1) result = Multiply(result, a);
    a = Multiply(a, a);
    exponent >>= 1;
  }
  return result;
}
static uint8_t Coefficient(uint16_t row, uint16_t column, uint16_t data) {
  if (row < data) return row == column ? 1 : 0;
  return Inverse(static_cast<uint8_t>(row ^ column));
}
static void CheckPolicy(const Protection& policy) {
  policy.Validate();
  if (policy.kind != ProtectionKind::kReedSolomon) throw std::invalid_argument("reference codec requires EC policy");
}

std::vector<EcShard> EncodeReferenceEc(const Protection& policy, const std::vector<uint8_t>& input) {
  CheckPolicy(policy);
  const uint64_t physical = policy.PhysicalBytes(input.size());
  const size_t count = policy.data + policy.parity;
  const size_t shard_bytes = physical / count;
  std::vector<EcShard> shards;
  for (size_t row = 0; row < count; ++row)
    shards.push_back({static_cast<uint16_t>(row), std::vector<uint8_t>(shard_bytes, 0)});
  for (size_t i = 0; i < input.size(); ++i) shards[i / shard_bytes].bytes[i % shard_bytes] = input[i];
  for (size_t row = policy.data; row < count; ++row) {
    for (uint16_t column = 0; column < policy.data; ++column) {
      const uint8_t coefficient = Coefficient(row, column, policy.data);
      for (size_t i = 0; i < shard_bytes; ++i) shards[row].bytes[i] ^= Multiply(coefficient, shards[column].bytes[i]);
    }
  }
  return shards;
}
std::vector<uint8_t> DecodeReferenceEc(const Protection& policy, uint64_t logical_bytes,
                                       const std::vector<EcShard>& available) {
  CheckPolicy(policy);
  const size_t shard_bytes = policy.PhysicalBytes(logical_bytes) / (policy.data + policy.parity);
  if (available.size() < policy.data) throw std::invalid_argument("insufficient shards");
  std::vector<bool> seen(policy.data + policy.parity, false);
  for (const EcShard& shard : available) {
    if (shard.index >= seen.size() || seen[shard.index] || shard.bytes.size() != shard_bytes)
      throw std::invalid_argument("invalid shard set");
    seen[shard.index] = true;
  }
  const size_t k = policy.data;
  std::vector<std::vector<uint8_t>> matrix(k, std::vector<uint8_t>(2 * k, 0));
  for (size_t row = 0; row < k; ++row) {
    for (size_t column = 0; column < k; ++column)
      matrix[row][column] = Coefficient(available[row].index, column, policy.data);
    matrix[row][k + row] = 1;
  }
  for (size_t column = 0; column < k; ++column) {
    size_t pivot = column;
    while (pivot < k && !matrix[pivot][column]) ++pivot;
    if (pivot == k) throw std::runtime_error("singular shard matrix");
    std::swap(matrix[pivot], matrix[column]);
    const uint8_t inverse = Inverse(matrix[column][column]);
    for (size_t j = 0; j < 2 * k; ++j) matrix[column][j] = Multiply(matrix[column][j], inverse);
    for (size_t row = 0; row < k; ++row) {
      if (row == column) continue;
      const uint8_t factor = matrix[row][column];
      for (size_t j = 0; j < 2 * k; ++j) matrix[row][j] ^= Multiply(factor, matrix[column][j]);
    }
  }
  std::vector<uint8_t> result(static_cast<size_t>(logical_bytes), 0);
  for (size_t row = 0; row < k; ++row) {
    for (size_t source = 0; source < k; ++source) {
      const uint8_t coefficient = matrix[row][k + source];
      for (size_t i = 0; i < shard_bytes && row * shard_bytes + i < result.size(); ++i)
        result[row * shard_bytes + i] ^= Multiply(coefficient, available[source].bytes[i]);
    }
  }
  return result;
}
}  // namespace kyte::v2
