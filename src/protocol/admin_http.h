#pragma once
#include <cstddef>
namespace kyte::v2::local {
class AdminHttpProtocol {
 public:
  static constexpr size_t kCommandBytes = 1024;
  static constexpr size_t kHeaderBytes = 4096;
  static constexpr size_t kBodyBytes = kCommandBytes - 4;
};
}  // namespace kyte::v2::local
