#pragma once
#include <array>
#include <cstdint>
#include <span>
#include <cstddef>

namespace kyte::v2::local {
// Systematic RS(6,3), GF(256)/0x11d, parity row i, column j = 1/(i XOR j).
// Same generator as ISA-L gf_gen_cauchy1_matrix. Offsets are shard-local.
class EcRepair {
 public:
  static constexpr size_t kData=6,kTotal=9;
  using Shards=std::array<uint16_t,kData>;
  bool Prepare(const Shards& sources,uint16_t target);
  void Accumulate(size_t source,const uint8_t* input,uint8_t* output,size_t bytes) const;
 private:
  static uint8_t Multiply(uint8_t a,uint8_t b);
  static uint8_t Inverse(uint8_t n);
  static uint8_t Coefficient(size_t row,size_t column);
  std::array<std::array<uint8_t,256>,kData> table_{};
};
}
