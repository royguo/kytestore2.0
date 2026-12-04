#include <algorithm>
#include <array>
#include <cassert>
#include <cstdint>
#include <limits>

#include "kytestore/common/system_util.h"
#include "kytestore/common/text.h"

namespace kytestore::tests::common_util {

template <class T>
static void DecimalPrefix(T value) {
  const auto expected = std::to_string(value);
  std::string owned{"v="};
  text::AppendDecimal(owned, value);
  assert(owned == "v=" + expected);
  for (size_t width = 0; width <= 32; ++width) {
    std::array<char, 34> bytes;
    bytes.fill('!');
    text::Writer out(std::span{bytes}.subspan(1, width));
    out.Decimal(value);
    out.Append('/');
    const auto reference = (expected + '/').substr(0, width);
    assert(out.Size() == reference.size());
    assert(std::string_view(bytes.data() + 1, out.Size()) == reference);
    assert(bytes.front() == '!' && bytes[width + 1] == '!');
  }
}

int Entry(int, char**) {
  DecimalPrefix(std::numeric_limits<int64_t>::min());
  DecimalPrefix(std::numeric_limits<uint64_t>::max());
  DecimalPrefix(0U);
  DecimalPrefix(int16_t{-23});

  using namespace std::string_view_literals;
  const char embedded[] = "a\0b";
  assert(text::CStringView({}).empty());
  assert(text::CStringView(embedded) == "a");
  assert(text::CStringView(std::span{"abc"}.first(2)) == "ab");
  assert(text::Concat({}).empty());
  assert(text::Concat({"a\0b"sv, {}, "/", "c"}) == "a\0b/c"sv);
  const std::string long_piece(4096, 'x');
  assert(text::Concat({long_piece, long_piece}) == long_piece + long_piece);

  std::array<char, 8> dest{};
  const auto parts = {"ab"sv, "\0cd"sv};
  for (size_t width = 0; width <= dest.size() - 1; ++width) {
    dest.fill('!');
    const auto n = text::CopyCString(std::span{dest}.first(width), parts);
    assert(n == std::min<size_t>(width ? width - 1 : 0, 5));
    assert(std::string_view(dest.data(), n) == "ab\0cd"sv.substr(0, n));
    if (width) assert(dest[n] == '\0');
    assert(dest[width] == '!');
  }
  char shared[] = "abcdef";
  assert(text::CopyCString(std::span{shared}.subspan(1), {std::string_view(shared, 5)}) == 5);
  assert(std::string_view(shared) == "aabcde");

  static_assert(SystemUtil::DeadlineAfter(UINT64_MAX - 2, 5) == UINT64_MAX);
  static_assert(SystemUtil::DeadlineAfter(18, 3) == 21);
  const auto before = SystemUtil::MonotonicNanos();
  const auto millis = SystemUtil::MonotonicMillis();
  assert(before / 1000000 <= millis && millis <= SystemUtil::MonotonicNanos() / 1000000);
  assert(SystemUtil::ProcessStartUnixNanos() == SystemUtil::ProcessStartUnixNanos());
  return 0;
}
}  // namespace kytestore::tests::common_util
