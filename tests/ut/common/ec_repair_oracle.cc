#include "ut/common/ec_repair_oracle.h"

#include <cassert>
#include <cstdint>

namespace kytestore::tests::ec_repair {
// Bitwise GF(256) arithmetic independent of the production encoder and its tables.
static uint8_t Product(unsigned a, unsigned b) {
  unsigned polynomial = 0;
  for (unsigned i = 0; i < 8; ++i)
    if ((b >> i) & 1) polynomial ^= a << i;
  for (int i = 14; i >= 8; --i)
    if ((polynomial >> i) & 1) polynomial ^= 0x11dU << (i - 8);
  return uint8_t(polynomial);
}
std::string Parity(std::span<const std::string> data, size_t ordinal) {
  assert(!data.empty() && data.size() + ordinal < 256);
  const auto row = data.size() + ordinal;
  std::string parity(data.front().size(), 0);
  for (size_t column = 0; column < data.size(); ++column) {
    assert(data[column].size() == parity.size());
    unsigned factor = 1;
    while (Product(factor, row ^ column) != 1) ++factor;
    for (size_t j = 0; j < parity.size(); ++j) parity[j] ^= char(Product(factor, uint8_t(data[column][j])));
  }
  return parity;
}
void Encode(std::array<std::string, 9>& shards, size_t bytes) {
  for (size_t i = 0; i < 6; ++i) {
    shards[i].resize(bytes);
    for (size_t j = 0; j < bytes; ++j) shards[i][j] = char((j * 37) ^ (i * 17 + j / 13));
  }
  for (size_t i = 6; i < 9; ++i) shards[i] = Parity(std::span(shards).first(6), i - 6);
}
}  // namespace kytestore::tests::ec_repair
