#pragma once
#include <charconv>
#include <string_view>
namespace kyte::protocol {
template <class T>
inline bool ParseFrameNumber(std::string_view s, T& out) {
  auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
  return ec == std::errc{} && end == s.data() + s.size();
}
}  // namespace kyte::protocol
