#pragma once
#include <array>
#include <cstddef>
#include <cstdint>

namespace kyte::protocol {
// GF(256) with the primitive polynomial 0x11d. Cauchy rows match gf_gen_cauchy1_matrix.
class RsField {
 public:
  static constexpr uint8_t Multiply(uint8_t a, uint8_t b) {
    uint8_t value = 0;
    while (b) {
      if (b & 1) value ^= a;
      a = uint8_t((a << 1) ^ ((a & 128) ? 0x1d : 0));
      b >>= 1;
    }
    return value;
  }
  static constexpr uint8_t Inverse(uint8_t n) {
    uint8_t value = 1;
    for (unsigned power = 254; power; power >>= 1) {
      if (power & 1) value = Multiply(value, n);
      n = Multiply(n, n);
    }
    return value;
  }
  static constexpr uint8_t Coefficient(size_t data, size_t row, size_t column) {
    return row < data ? uint8_t(row == column) : Inverse(uint8_t(row ^ column));
  }
  static const std::array<uint8_t, 256>& Products(uint8_t coefficient) {
    static const auto table = [] {
      std::array<std::array<uint8_t, 256>, 256> t{};
      for (size_t i = 0; i < 256; ++i)
        for (size_t j = 0; j < 256; ++j) t[i][j] = Multiply(i, j);
      return t;
    }();
    return table[coefficient];
  }
};
}  // namespace kyte::protocol
