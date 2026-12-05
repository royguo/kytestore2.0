#pragma once
#include <cstdint>
#include <string_view>
namespace kyte::v2::local {
// Castagnoli CRC, reflected polynomial 0x82f63b78, initial/final XOR all ones.
// Extend takes a finalized checksum; Extend(0, bytes) equals Crc32c(bytes).
std::uint32_t ExtendCrc32c(std::uint32_t initial, std::string_view bytes) noexcept;
std::uint32_t Crc32c(std::string_view bytes) noexcept;
namespace crc32c {
// Explicit paths for differential tests and portability benchmarks. Hardware
// entry remains safe on CPUs lacking SSE4.2 and falls back to PortableExtend.
std::uint32_t PortableExtend(std::uint32_t initial, std::string_view bytes) noexcept;
bool HardwareAvailable() noexcept;
std::uint32_t HardwareExtend(std::uint32_t initial, std::string_view bytes) noexcept;
}  // namespace crc32c
}  // namespace kyte::v2::local
