#pragma once

#include <random>
#include <span>

namespace kytestore::tests {
// Consume one engine draw per byte. The caller owns the seed and can replay the same sequence across operations.
inline void FillRandomBytes(std::span<char> bytes, std::uniform_random_bit_generator auto& engine) {
  for (char& byte : bytes) byte = static_cast<char>(engine() & 0xffu);
}
}  // namespace kytestore::tests
