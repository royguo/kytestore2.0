#pragma once
#include <array>
#include <string>
#include <string_view>

#include "kytestore/client/result.h"

namespace kyte::protocol {
// Internal control services exchange bounded, zero-padded UTF-8/ASCII fields.
class ControlFrame {
 public:
  static constexpr size_t kBytes = 384;
  using Frame = std::array<char, kBytes>;

 protected:
  using Fields = std::array<std::string_view, 13>;
  static size_t Split(const Frame&, Fields&);
  static unsigned EncodeHint(const kytestore::client::Result&);
  static bool DecodeHint(std::string_view, kytestore::client::Result&);
  static void Finish(const std::string&, Frame&);
};
}  // namespace kyte::protocol
