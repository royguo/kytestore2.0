#pragma once
#include <array>
#include <cstdint>
#include <initializer_list>
#include <string_view>
#include <variant>

#include "kytestore/client/result.h"

namespace kyte::protocol {
// Internal control services exchange bounded, zero-padded UTF-8/ASCII fields.
class ControlFrame {
 public:
  static constexpr size_t kBytes = 384;
  using Frame = std::array<char, kBytes>;

 protected:
  using Fields = std::array<std::string_view, 15>;
  static size_t Split(const Frame&, Fields&);
  static unsigned EncodeHint(const kytestore::client::Result&);
  static bool DecodeHint(std::string_view, kytestore::client::Result&);
  using TextField = std::variant<std::string_view, uint64_t>;
  // Write tab-delimited fields and zero padding. Return the payload length, capped before the final NUL.
  static size_t EncodeFields(Frame&, std::string_view prefix, std::initializer_list<TextField>);
};
}  // namespace kyte::protocol
