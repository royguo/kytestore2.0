#include "kyte/protocol/control_frame.h"

#include <algorithm>
#include <charconv>
#include <limits>

#include "kytestore/system_util.h"

namespace kyte::protocol {
unsigned ControlFrame::EncodeHint(const kytestore::client::Result& result) {
  using kytestore::client::Code;
  if (result.ok())
    return control::ReplyHint{control::FailureScope::Request, control::Execution::OperationDecided}.Encode();
  if (result.code == Code::kOutcomeUnknown)
    return control::ReplyHint{control::FailureScope::Dependency, control::Execution::MayHaveApplied}.Encode();
  if (result.code == Code::kNamespaceMismatch)
    return control::ReplyHint{control::FailureScope::Endpoint, control::Execution::NoEffectThisAttempt}.Encode();
  return result.control_hint.Encode();
}
bool ControlFrame::DecodeHint(std::string_view field, kytestore::client::Result& result) {
  uint64_t value;
  if (!kytestore::SystemUtil::ParseUnsigned(field, value) || !control::ReplyHint::Decode(value, result.control_hint) ||
      EncodeHint(result) != value)
    return false;
  if (!result.ok() && result.control_hint.execution == control::Execution::OperationDecided) {
    // Only these business rejections can be persisted with an operation receipt.
    using kytestore::client::Code;
    return result.code == Code::kAlreadyExists || result.code == Code::kNotFound ||
           result.code == Code::kInvalidArgument || result.code == Code::kConflict ||
           result.code == Code::kOutOfRange || result.code == Code::kUnsupported;
  }
  return true;
}
size_t ControlFrame::Split(const Frame& frame, Fields& fields) {
  auto zero = std::find(frame.begin(), frame.end(), '\0');
  if (zero == frame.end() || std::any_of(zero, frame.end(), [](char c) { return c != 0; })) return 0;
  std::string_view text(frame.data(), static_cast<size_t>(zero - frame.begin()));
  for (size_t i = 0; i < fields.size(); ++i) {
    auto sep = text.find('\t');
    fields[i] = text.substr(0, sep);
    if (sep == text.npos) return i + 1;
    text.remove_prefix(sep + 1);
  }
  return 0;
}
size_t ControlFrame::EncodeFields(Frame& frame, std::string_view prefix, std::initializer_list<TextField> fields) {
  const size_t limit = frame.size() - 1;
  size_t used = prefix.copy(frame.data(), limit);
  for (const auto& field : fields) {
    if (used == limit) break;
    frame[used++] = '\t';
    if (const auto* number = std::get_if<uint64_t>(&field)) {
      constexpr size_t kMaxDigits = std::numeric_limits<uint64_t>::digits10 + 1;
      if (limit - used >= kMaxDigits) {
        used = std::to_chars(frame.data() + used, frame.data() + limit, *number).ptr - frame.data();
        continue;
      }
      // Preserve a partial decimal field when an oversized frame ends in the middle of a number.
      char digits[kMaxDigits];
      const auto end = std::to_chars(digits, digits + sizeof(digits), *number).ptr;
      used += std::string_view(digits, end - digits).copy(frame.data() + used, limit - used);
    } else {
      used += std::get<std::string_view>(field).copy(frame.data() + used, limit - used);
    }
  }
  std::fill(frame.begin() + used, frame.end(), '\0');
  return used;
}
}  // namespace kyte::protocol
