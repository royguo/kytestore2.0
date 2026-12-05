#pragma once
#include <string>
namespace kyte::v2 {
enum class ErrorCode { kOk, kInvalidConfig, kInvalidState, kStartupFailed };
struct Status {
  ErrorCode code = ErrorCode::kOk;  // Stable result code for callers.
  std::string message;              // Human-readable error detail.
  bool ok() const noexcept { return code == ErrorCode::kOk; }
  static Status InvalidConfig(std::string message);
  static Status InvalidState(std::string message);
};
}  // namespace kyte::v2
