#include <openssl/sha.h>

#include <bit>
#include <cassert>

#include "protocol/uaw_tail.h"
#include "ut/common/ec_repair_oracle.h"

namespace kytestore::tests::ec_repair {
using kyte::protocol::RsDecoder;

// Independent bitwise polynomial oracle for the six systematic and three parity shards.
static uint8_t Product(unsigned a, unsigned b) {
  unsigned polynomial = 0;
  for (unsigned i = 0; i < 8; ++i)
    if ((b >> i) & 1) polynomial ^= a << i;
  for (int i = 14; i >= 8; --i)
    if ((polynomial >> i) & 1) polynomial ^= 0x11dU << (i - 8);
  return uint8_t(polynomial);
}
void Encode(std::array<std::string, 9>& shards, size_t bytes) {
  for (size_t i = 0; i < 9; ++i) shards[i].resize(bytes);
  for (size_t i = 0; i < 6; ++i)
    for (size_t j = 0; j < bytes; ++j) shards[i][j] = char((j * 37) ^ (i * 17 + j / 13));
  for (size_t i = 6; i < 9; ++i)
    for (size_t j = 0; j < 6; ++j) {
      unsigned inverse = 1;
      while (Product(inverse, i ^ j) != 1) ++inverse;
      for (size_t k = 0; k < bytes; ++k) shards[i][k] ^= char(Product(inverse, uint8_t(shards[j][k])));
    }
}
void DynamicGeometry(size_t data, size_t parity) {
  constexpr size_t length = 19;
  std::vector<std::string> shards(data + parity, std::string(length, 0));
  for (size_t i = 0; i < data; ++i)
    for (size_t j = 0; j < length; ++j) shards[i][j] = char(i * 31 + j * 17);
  for (size_t row = data; row < shards.size(); ++row)
    for (size_t column = 0; column < data; ++column) {
      unsigned factor = 1;
      while (Product(factor, row ^ column) != 1) ++factor;
      for (size_t j = 0; j < length; ++j) shards[row][j] ^= char(Product(factor, uint8_t(shards[column][j])));
    }
  std::vector<uint16_t> rows;
  for (size_t i = parity; i < shards.size(); ++i) rows.push_back(i);
  for (size_t target = 0; target < parity; ++target) {
    RsDecoder decoder;
    assert(decoder.Prepare(data, parity, rows, target));
    std::string out(length, 0);
    for (size_t i = 0; i < data; ++i)
      decoder.Accumulate(i, reinterpret_cast<const uint8_t*>(shards[rows[i]].data()),
                         reinterpret_cast<uint8_t*>(out.data()), length);
    assert(out == shards[target]);
  }
}
void TailIntegrity() {
  const kytestore::EcLayout ec{2, 1, 8};
  kyte::meta::ReadTail cut;
  cut.protected_end = 7;
  std::vector<std::string> pieces{"abcd", std::string("efg\0", 4), ""};
  std::vector<uint8_t> available{1, 1, 0};
  const std::string source = "abcdefg";
  SHA256(reinterpret_cast<const uint8_t*>(source.data()), source.size(), cut.digest.data());
  std::string verified;
  using kyte::protocol::UawTail;
  assert(UawTail::Restore(cut, ec, pieces, available, verified).ok() && verified == source);
  pieces[1][1] ^= 1;
  verified.clear();
  assert(UawTail::Restore(cut, ec, pieces, available, verified).code == KYTESTORE_CRC_FAILED && verified.empty());
  // Two incorrect but locally coherent data rows require replacing both.
  const kytestore::EcLayout two_parities{2, 2, 8};
  std::vector<std::string> four{"abcd", std::string("efg\0", 4), std::string(4, 0), std::string(4, 0)};
  for (size_t row = 2; row < 4; ++row)
    for (size_t col = 0; col < 2; ++col) {
      unsigned factor = 1;
      while (Product(factor, row ^ col) != 1) ++factor;
      for (size_t j = 0; j < 4; ++j) four[row][j] ^= char(Product(factor, uint8_t(four[col][j])));
    }
  four[0][1] ^= 7;
  four[1][2] ^= 1;
  const std::array<uint16_t, 4> rows{0, 1, 2, 3};
  for (size_t n : {2, 3})
    assert(UawTail::RestoreWithNewest(cut, two_parities, four, std::span(rows).first(n), 0, {}, verified).code ==
               KYTESTORE_CRC_FAILED &&
           verified.empty());
  assert(UawTail::RestoreWithNewest(cut, two_parities, four, rows, 0, {}, verified).ok() && verified == source);
  verified.clear();
  four[3][0] ^= 1;
  assert(UawTail::RestoreWithNewest(cut, two_parities, four, rows, 0, {}, verified).code == KYTESTORE_CRC_FAILED);
  auto expired = UawTail::RestoreWithNewest(cut, two_parities, four, rows, 0, kyte::v2::local::IoDeadline(0), verified);
  assert(expired.code == KYTESTORE_DEADLINE_EXCEEDED && !expired.cause_code && verified.empty());
  available[0] = 0;
  assert(UawTail::Restore(cut, ec, pieces, available, verified).code == KYTESTORE_UNAVAILABLE && verified.empty());
}
int Entry(int, char**) {
  DynamicGeometry(2, 2);
  DynamicGeometry(5, 3);
  DynamicGeometry(48, 16);
  TailIntegrity();
  std::array<std::string, 9> shards;
  Encode(shards, 71);
  for (unsigned mask = 0; mask < 512; ++mask) {
    if (std::popcount(mask) != 6) continue;
    std::array<uint16_t, 6> inputs{};
    size_t index = 0;
    for (unsigned i = 0; i < 9; ++i)
      if (mask & (1U << i)) inputs[index++] = i;
    for (uint16_t missing = 0; missing < 9; ++missing) {
      RsDecoder repair;
      assert(repair.Prepare(6, 3, inputs, missing));
      std::string output(71, 0);
      for (size_t i = 0; i < 6; ++i)
        repair.Accumulate(i, reinterpret_cast<const uint8_t*>(shards[inputs[i]].data()),
                          reinterpret_cast<uint8_t*>(output.data()), output.size());
      assert(output == shards[missing]);
    }
  }
  RsDecoder codec;
  assert(!codec.Prepare(6, 3, std::array<uint16_t, 6>{0, 0, 1, 2, 3, 4}, 5));
  assert(!codec.Prepare(6, 3, std::array<uint16_t, 6>{0, 1, 2, 3, 4, 9}, 5));
  assert(!codec.Prepare(6, 3, std::array<uint16_t, 6>{0, 1, 2, 3, 4, 5}, 9));
  return 0;
}
}  // namespace kytestore::tests::ec_repair
