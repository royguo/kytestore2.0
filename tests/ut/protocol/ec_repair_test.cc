#include <openssl/sha.h>

#include <bit>
#include <cassert>

#include "protocol/uaw_tail.h"
#include "ut/common/ec_repair_oracle.h"

namespace kytestore::tests::ec_repair {
using kyte::protocol::RsDecoder;

void DynamicGeometry(size_t data, size_t parity) {
  constexpr size_t length = 19;
  std::vector<std::string> shards(data + parity, std::string(length, 0));
  for (size_t i = 0; i < data; ++i)
    for (size_t j = 0; j < length; ++j) shards[i][j] = char(i * 31 + j * 17);
  for (size_t row = data; row < shards.size(); ++row) shards[row] = Parity(std::span(shards).first(data), row - data);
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
  for (size_t row = 2; row < 4; ++row) four[row] = Parity(std::span(four).first(2), row - 2);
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
