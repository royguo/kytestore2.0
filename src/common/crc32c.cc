#include "common/crc32c.h"

#include <array>
#include <cstring>
#include <limits>
#if (defined(__x86_64__) || defined(__i386__)) && (defined(__GNUC__) || defined(__clang__)) && \
    !defined(KYTE_CRC32C_FORCE_PORTABLE)
#define KYTE_X86_CRC32C 1
#include <nmmintrin.h>
#ifdef KYTE_HAVE_ISAL_CRC32C
#include <crc.h>
#endif
#endif

namespace kyte::v2::local {
namespace crc32c {
static constexpr std::array<std::uint32_t, 256> MakeTable() {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t value = 0; value < table.size(); ++value) {
    std::uint32_t crc = value;
    for (unsigned bit = 0; bit < 8; ++bit) crc = (crc >> 1) ^ (0x82f63b78U & (0U - (crc & 1U)));
    table[value] = crc;
  }
  return table;
}
constexpr auto kTable = MakeTable();
#ifdef KYTE_X86_CRC32C
// Multiplication by x^(8*bytes) in the reflected Castagnoli field. Generate the
// four-byte lookup from 32 basis vectors, not a runtime matrix calculation.
static constexpr auto MakeShiftTable(size_t bytes) {
  std::array<uint32_t, 32> basis{};
  for (size_t bit = 0; bit < 32; ++bit) {
    uint32_t crc = uint32_t(1) << bit;
    for (size_t i = 0; i < bytes; ++i) crc = kTable[crc & 255] ^ (crc >> 8);
    basis[bit] = crc;
  }
  std::array<std::array<uint32_t, 256>, 4> table{};
  for (size_t byte = 0; byte < 4; ++byte)
    for (size_t value = 0; value < 256; ++value)
      for (size_t bit = 0; bit < 8; ++bit)
        if (value & (1U << bit)) table[byte][value] ^= basis[byte * 8 + bit];
  return table;
}
constexpr auto kShift1024 = MakeShiftTable(1024), kShift256 = MakeShiftTable(256);
template <class Table>
static inline uint32_t Shift(uint32_t crc, const Table& table) {
  return table[0][crc & 255] ^ table[1][(crc >> 8) & 255] ^ table[2][(crc >> 16) & 255] ^ table[3][crc >> 24];
}
#ifdef __x86_64__
// Three independent accumulators hide CRC32 instruction latency. The second and
// third streams start at RAW zero; shifting/XOR joins them before final XOR.
template <size_t Block, class Table>
__attribute__((target("sse4.2"))) static uint32_t Parallel(uint32_t crc, const char*& data, size_t& size,
                                                           const Table& table) noexcept {
  while (size >= 3 * Block) {
    uint64_t a = crc, b = 0, c = 0;
    for (size_t i = 0; i < Block; i += 8) {
      uint64_t x, y, z;
      std::memcpy(&x, data + i, 8);
      std::memcpy(&y, data + Block + i, 8);
      std::memcpy(&z, data + 2 * Block + i, 8);
      a = _mm_crc32_u64(a, x);
      b = _mm_crc32_u64(b, y);
      c = _mm_crc32_u64(c, z);
    }
    crc = Shift(Shift(static_cast<uint32_t>(a), table) ^ static_cast<uint32_t>(b), table) ^ static_cast<uint32_t>(c);
    data += 3 * Block;
    size -= 3 * Block;
  }
  return crc;
}
#endif
// Target applies ONLY to this function; the binary's other code remains baseline.
__attribute__((target("sse4.2"))) static std::uint32_t HardwareImpl(std::uint32_t initial,
                                                                    std::string_view bytes) noexcept {
  std::uint32_t crc = ~initial;
  const char* data = bytes.data();
  std::size_t size = bytes.size();
#ifdef KYTE_HAVE_ISAL_CRC32C
  // Keep short headers on the scalar instruction path. ISA-L folds larger buffers in parallel and accepts
  // the unfinalized CRC. Its historical API takes a mutable pointer and a signed 32-bit byte count.
  if (size >= 256) {
    constexpr auto kMaxBlock = static_cast<size_t>(std::numeric_limits<int>::max());
    auto* input = reinterpret_cast<unsigned char*>(const_cast<char*>(data));
    while (size > kMaxBlock) {
      crc = crc32_iscsi(input, static_cast<int>(kMaxBlock), crc);
      input += kMaxBlock;
      size -= kMaxBlock;
    }
    return ~crc32_iscsi(input, static_cast<int>(size), crc);
  }
#endif
#ifdef __x86_64__
  crc = Parallel<1024>(crc, data, size, kShift1024);
  crc = Parallel<256>(crc, data, size, kShift256);
  while (size >= 8) {
    std::uint64_t word;
    std::memcpy(&word, data, sizeof(word));
    crc = static_cast<std::uint32_t>(_mm_crc32_u64(crc, word));
    data += 8;
    size -= 8;
  }
#endif
  while (size >= 4) {
    std::uint32_t word;
    std::memcpy(&word, data, sizeof(word));
    crc = _mm_crc32_u32(crc, word);
    data += 4;
    size -= 4;
  }
  while (size) {
    crc = _mm_crc32_u8(crc, static_cast<unsigned char>(*data));
    ++data;
    --size;
  }
  return ~crc;
}
static bool DetectHardware() noexcept {
  __builtin_cpu_init();
  return __builtin_cpu_supports("sse4.2");
}
#endif
using ExtendFunction = std::uint32_t (*)(std::uint32_t, std::string_view) noexcept;
static ExtendFunction SelectFunction() noexcept {
#ifdef KYTE_X86_CRC32C
  if (crc32c::HardwareAvailable()) return &HardwareImpl;
#endif
  return &crc32c::PortableExtend;
}
std::uint32_t PortableExtend(std::uint32_t initial, std::string_view bytes) noexcept {
  std::uint32_t crc = ~initial;
  for (const unsigned char byte : bytes) crc = kTable[(crc ^ byte) & 255] ^ (crc >> 8);
  return ~crc;
}
bool HardwareAvailable() noexcept {
#ifdef KYTE_X86_CRC32C
  static const bool available = DetectHardware();
  return available;
#else
  return false;
#endif
}
std::uint32_t HardwareExtend(std::uint32_t initial, std::string_view bytes) noexcept {
#ifdef KYTE_X86_CRC32C
  if (HardwareAvailable()) return HardwareImpl(initial, bytes);
#endif
  return PortableExtend(initial, bytes);
}
}  // namespace crc32c
std::uint32_t ExtendCrc32c(std::uint32_t initial, std::string_view bytes) noexcept {
  static const auto extend = crc32c::SelectFunction();
  return extend(initial, bytes);
}
std::uint32_t Crc32c(std::string_view bytes) noexcept { return ExtendCrc32c(0, bytes); }
}  // namespace kyte::v2::local
