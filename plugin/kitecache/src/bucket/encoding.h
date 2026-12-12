#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace kytestore::kitecache::encoding {
// Big endian also preserves bytewise ordering of policy ranks. Callers validate widths before decoding.
inline void Append(std::string& out, uint64_t value, size_t bytes) {
  while (bytes) out.push_back(static_cast<char>(value >> (8 * --bytes)));
}
inline uint64_t Read(std::string_view bytes) {
  uint64_t result = 0;
  for (unsigned char c : bytes) result = (result << 8) | c;
  return result;
}
}  // namespace kytestore::kitecache::encoding
