#pragma once

#include <algorithm>
#include <charconv>
#include <concepts>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>

namespace kytestore::text {

// Borrow a bounded C field. A completely filled field has no terminator and contributes its full width.
inline std::string_view CStringView(std::span<const char> field) noexcept {
  return field.empty() ? std::string_view{} : std::string_view(field.data(), ::strnlen(field.data(), field.size()));
}

// Append to caller-owned storage without allocation. Size counts actual bytes. Once full, the writer
// retains the leading bytes of the stream. The caller owns any terminator or padding required by its format.
class Writer {
 public:
  explicit Writer(std::span<char> storage) noexcept : storage_(storage) {}
  size_t Size() const noexcept { return size_; }
  void Append(char c) noexcept {
    if (size_ < storage_.size()) storage_[size_++] = c;
  }
  void Append(std::string_view value) noexcept {
    const size_t n = std::min(value.size(), storage_.size() - size_);
    if (n) std::memmove(storage_.data() + size_, value.data(), n);
    size_ += n;
  }
  template <std::integral T>
    requires(!std::same_as<T, bool>)
  void Decimal(T value) noexcept {
    const size_t available = storage_.size() - size_;
    if (!available) return;
    if (available >= MaxDigits<T>()) {
      size_ = std::to_chars(storage_.data() + size_, storage_.data() + storage_.size(), value).ptr - storage_.data();
      return;
    }
    // to_chars does not specify partial output. Encode once locally to preserve truncation at every digit.
    char digits[MaxDigits<T>()];
    const auto end = std::to_chars(digits, digits + sizeof(digits), value).ptr;
    Append(std::string_view(digits, static_cast<size_t>(end - digits)));
  }
  template <std::integral T>
  static constexpr size_t MaxDigits() noexcept {
    return std::numeric_limits<T>::digits10 + 1 + std::numeric_limits<T>::is_signed;
  }

 private:
  std::span<char> storage_;  // Writable extent borrowed from the caller for the writer's lifetime.
  size_t size_ = 0;          // Number of bytes written, excluding any terminator supplied by the caller.
};

template <std::integral T>
  requires(!std::same_as<T, bool>)
inline void AppendDecimal(std::string& out, T value) {
  char digits[Writer::MaxDigits<T>()];
  Writer encoded(digits);
  encoded.Decimal(value);
  out.append(digits, encoded.Size());
}

// Join borrowed pieces into a terminated C destination. Embedded NUL bytes are copied verbatim.
// Empty storage accepts zero bytes. Other sizes reserve one byte for the terminator.
inline size_t CopyCString(std::span<char> out, std::initializer_list<std::string_view> pieces) noexcept {
  if (out.empty()) return 0;
  Writer writer(out.first(out.size() - 1));
  for (auto piece : pieces) writer.Append(piece);
  out[writer.Size()] = '\0';
  return writer.Size();
}

// Build an owned result with a single capacity reservation. Pieces may include embedded NUL bytes.
inline std::string Concat(std::initializer_list<std::string_view> pieces) {
  std::string result;
  size_t bytes = 0;
  for (auto piece : pieces) {
    if (piece.size() > result.max_size() - bytes) throw std::length_error("concatenated text is too large");
    bytes += piece.size();
  }
  result.reserve(bytes);
  for (auto piece : pieces) result.append(piece);
  return result;
}

}  // namespace kytestore::text
