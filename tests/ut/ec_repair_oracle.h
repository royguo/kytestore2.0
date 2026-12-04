#pragma once
#include <array>
#include <cstddef>
#include <string>

namespace kytestore::tests::ec_repair {
void Encode(std::array<std::string, 9>& shards, std::size_t bytes);
}
