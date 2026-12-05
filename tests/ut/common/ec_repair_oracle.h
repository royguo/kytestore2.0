#pragma once
#include <array>
#include <cstddef>
#include <span>
#include <string>

namespace kytestore::tests::ec_repair {
std::string Parity(std::span<const std::string> data, std::size_t ordinal);
void Encode(std::array<std::string, 9>& shards, std::size_t bytes);
}  // namespace kytestore::tests::ec_repair
