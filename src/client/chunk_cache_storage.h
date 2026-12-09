#pragma once

#include <cstdint>
#include <filesystem>
#include <span>
#include <string_view>

namespace kytestore::client {
// Each SDK owns an exclusive generation. The shared parent lock protects creation and orphan claims.
class CacheSession {
 public:
  explicit CacheSession(std::string_view directory);
  ~CacheSession();
  CacheSession(const CacheSession&) = delete;
  std::filesystem::path path;  // Private root containing namespace directories.
 private:
  int lock_ = -1;
};

class CacheBlockFile {
 public:
  enum class Result { Hit, Miss, Error };
  static constexpr size_t kPage = 4096;
  static constexpr size_t kGroup = 512;  // Payload pages authenticated by one 4 KiB checksum page.
  static Result Transfer(const std::filesystem::path& path, uint32_t identity, uint32_t block_bytes, size_t local,
                         std::span<char> payload, bool fill, bool first_write, bool group_exists);
  static bool Remove(const std::filesystem::path& path) noexcept;

 private:
  struct Tag {
    uint32_t crc;    // CRC32C of page position, valid interval and payload.
    uint16_t begin;  // First verified byte in the logical 4 KiB page.
    uint16_t end;    // Exclusive verified end; an empty interval is a hole.
  };
  static_assert(kGroup * sizeof(Tag) == kPage);
  static uint32_t Checksum(uint32_t file_seed, size_t page, Tag, const char* data);
};
}  // namespace kytestore::client
