#include "chunk_cache_storage.h"

#include <fcntl.h>
#include <photon/io/aio-wrapper.h>
#include <sys/file.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <system_error>
#include <utility>

#include "common/crc32c.h"

namespace kytestore::client {
namespace fs = std::filesystem;
class CacheFd {
 public:
  explicit CacheFd(int fd = -1) : fd(fd) {}
  ~CacheFd() {
    if (fd >= 0) close(fd);
  }
  CacheFd(const CacheFd&) = delete;
  int fd;  // Owned Linux descriptor or -1.
};

CacheSession::CacheSession(std::string_view directory) {
  const auto root = fs::absolute(fs::path(directory)) / "kytestore-chunk-cache-v1";
  fs::create_directories(root);
  CacheFd guard(open(root.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
  if (guard.fd < 0 || flock(guard.fd, LOCK_EX) != 0) throw std::system_error(errno, std::generic_category());
  auto pattern = (root / "run-XXXXXX").string();
  if (!mkdtemp(pattern.data())) throw std::system_error(errno, std::generic_category());
  path = std::move(pattern);
  CacheFd session(open(path.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
  if (session.fd < 0 || flock(session.fd, LOCK_EX | LOCK_NB) != 0) {
    const auto error = errno;
    rmdir(path.c_str());
    throw std::system_error(error, std::generic_category());
  }
  // Claim whole orphan directories under the parent lock. The new generation's lock protects the
  // claimed trees while peers start. If this process dies, the next opener can reclaim them together.
  const auto retired = path / ".retired";
  bool collecting = false;
  for (const auto& old : fs::directory_iterator(root)) {
    const auto name = old.path().filename().string();
    if (name.size() != 10 || !name.starts_with("run-") || old.path() == path || !fs::is_directory(old.symlink_status()))
      continue;
    CacheFd dir(open(old.path().c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
    if (dir.fd < 0 || flock(dir.fd, LOCK_EX | LOCK_NB) != 0) continue;
    if (!collecting) {
      fs::create_directory(retired);
      collecting = true;
    }
    std::error_code ec;
    fs::rename(old.path(), retired / name, ec);
    // A live owner's destructor may have removed this name between enumeration and acquiring its lock.
    if (ec && ec != std::errc::no_such_file_or_directory) throw fs::filesystem_error("claim cache", old.path(), ec);
  }
  if (flock(guard.fd, LOCK_UN) != 0) throw std::system_error(errno, std::generic_category());
  if (collecting) fs::remove_all(retired);
  lock_ = std::exchange(session.fd, -1);
}
CacheSession::~CacheSession() {
  std::error_code ec;
  fs::remove_all(path, ec);
  if (lock_ >= 0) close(lock_);
}
bool CacheBlockFile::Remove(const fs::path& path) noexcept {
  if (unlink(path.c_str()) && errno != ENOENT) return false;
  try {
    const auto chunk = path.parent_path();
    rmdir(chunk.c_str());
    rmdir(chunk.parent_path().c_str());
  } catch (const std::bad_alloc&) {
  }
  return true;
}

uint32_t CacheBlockFile::Checksum(uint32_t file_seed, size_t page, Tag t, const char* data) {
  const std::array<uint32_t, 2> identity{static_cast<uint32_t>(page), (uint32_t(t.begin) << 16) | t.end};
  const auto seed =
      kyte::v2::local::ExtendCrc32c(file_seed, {reinterpret_cast<const char*>(identity.data()), sizeof(identity)});
  return kyte::v2::local::ExtendCrc32c(seed, {data + t.begin, size_t(t.end - t.begin)});
}
CacheBlockFile::Result CacheBlockFile::Transfer(const fs::path& path, uint32_t identity, uint32_t block_bytes,
                                                size_t local, std::span<char> payload, bool fill, bool first_write,
                                                bool group_exists) {
  const size_t first = local / kPage, last = (local + payload.size() - 1) / kPage;
  if (first_write) fs::create_directories(path.parent_path());
  CacheFd file(open(
      path.c_str(),
      O_CLOEXEC | O_DIRECT | O_NOFOLLOW | (fill ? O_RDWR : O_RDONLY) | (first_write ? O_CREAT | O_EXCL : 0), 0600));
  if (file.fd < 0) return Result::Error;
  // Set the logical envelope once. No payload blocks are allocated until a verified remote extent is written.
  const uint64_t pages = block_bytes / kPage;
  if (first_write && ftruncate(file.fd, (pages + (pages + kGroup - 1) / kGroup) * kPage) != 0) return Result::Error;
  const size_t data_bytes = (last - first + 1) * kPage;
  std::unique_ptr<void, decltype(&free)> mem(aligned_alloc(kPage, kPage + data_bytes), free);
  if (!mem) return Result::Miss;
  auto* tags = static_cast<Tag*>(mem.get());
  auto* data = static_cast<char*>(mem.get()) + kPage;
  const size_t group = first / kGroup;
  const off_t tag_at = group * (kGroup + 1) * kPage;
  const off_t data_at = tag_at + (1 + first % kGroup) * kPage;
  if (group_exists) {
    if (photon::libaio_pread(file.fd, tags, kPage, tag_at) != kPage) return Result::Error;
  } else {
    memset(tags, 0, kPage);
  }
  if (!fill && photon::libaio_pread(file.fd, data, data_bytes, data_at) != ssize_t(data_bytes)) return Result::Error;
  for (size_t p = first; p <= last; ++p) {
    auto& tag = tags[p % kGroup];
    auto* page = data + (p - first) * kPage;
    const auto lo = std::max(local, p * kPage), hi = std::min(local + payload.size(), (p + 1) * kPage);
    const auto begin = uint16_t(lo - p * kPage), end = uint16_t(hi - p * kPage);
    auto* bytes = payload.data() + (lo - local);
    if (fill) {
      Tag next{0, begin, end};
      if (begin || end < kPage) {
        // Preserve a touching interval only after verifying the previous payload. Disjoint reads cannot
        // certify the gap between them. A complete incoming page never requires a read-modify-write.
        const bool extend = tag.begin < tag.end && tag.end <= kPage && tag.begin <= end && begin <= tag.end &&
                            (tag.begin < begin || end < tag.end);
        if (extend) {
          const auto offset = data_at + (p - first) * kPage;
          if (photon::libaio_pread(file.fd, page, kPage, offset) != kPage ||
              tag.crc != Checksum(identity, p, tag, page))
            return Result::Error;
          const auto overlap = std::max(begin, tag.begin), limit = std::min(end, tag.end);
          if (overlap < limit && memcmp(page + overlap, bytes + (overlap - begin), limit - overlap) != 0)
            return Result::Error;
          next.begin = std::min(begin, tag.begin);
          next.end = std::max(end, tag.end);
        } else {
          memset(page, 0, kPage);
        }
      }
      memcpy(page + begin, bytes, hi - lo);
      tag = next;
      tag.crc = Checksum(identity, p, tag, page);
    } else {
      if (tag.begin >= tag.end || tag.end > kPage) return Result::Error;
      if (tag.crc != Checksum(identity, p, tag, page)) return Result::Error;
      if (begin < tag.begin || end > tag.end) return Result::Miss;
      memcpy(bytes, page + begin, hi - lo);
    }
  }
  if (fill && (photon::libaio_pwrite(file.fd, data, data_bytes, data_at) != ssize_t(data_bytes) ||
               photon::libaio_pwrite(file.fd, tags, kPage, tag_at) != kPage))
    return Result::Error;
  return Result::Hit;
}

}  // namespace kytestore::client
