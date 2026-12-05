#pragma once
#include <dirent.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include "chunkserver/chunk_types.h"
#include "common/system_util.h"
namespace kyte::v2::local {
class IoUtil {
 public:
  struct Fd {
    int value = -1;  // Owned file descriptor.
    ~Fd() {
      if (value >= 0) ::close(value);
    }
    Fd() = default;
    explicit Fd(int fd) : value(fd) {}
    Fd(const Fd&) = delete;
    Fd& operator=(const Fd&) = delete;
  };
  struct Directory {
    DIR* value = nullptr;  // Owned directory stream.
    ~Directory() {
      if (value) ::closedir(value);
    }
    explicit Directory(DIR* directory) : value(directory) {}
    Directory(const Directory&) = delete;
    Directory& operator=(const Directory&) = delete;
  };
  static Result Error(const char* stage) {
    const int error = errno;
    return {kytestore::client::IoCode(error), std::string(stage) + ": " + std::strerror(error)};
  }
  static Result Corrupt(const char* stage) { return {Code::kCorruption, stage}; }
  static Result Sync(int fd, bool directory = false) {
    int rc;
    do {
      rc = directory ? ::fsync(fd) : ::fdatasync(fd);
    } while (rc < 0 && errno == EINTR);
    return rc < 0 ? Error("metadata sync") : Result{};
  }
  static Result WriteDirect(int fd, const char* data, size_t size, off_t offset, const char* stage) {
    ssize_t written;
    do {
      written = ::pwrite(fd, data, size, offset);
    } while (written < 0 && errno == EINTR);
    if (written < 0) return Error(stage);
    if (size_t(written) != size) return {Code::kIoError, std::string(stage) + ": short direct write"};
    return {};
  }
  // Final write to a new file. The buffer and offset are page-aligned. Keep
  // the exact logical EOF on disk before the caller syncs and publishes it.
  template <size_t N>
  static Result WriteDirectTail(int fd, std::array<char, N>& buffer, size_t used, off_t offset, const char* stage) {
    static_assert(N % kPageBytes == 0);
    if (!used || used > N) return {Code::kInvalidArgument, "invalid direct-write tail size"};
    const size_t padded = (used + kPageBytes - 1) / kPageBytes * kPageBytes;
    std::fill(buffer.data() + used, buffer.data() + padded, 0);
    auto result = WriteDirect(fd, buffer.data(), padded, offset, stage);
    if (!result.ok() || padded == used) return result;
    int rc;
    do {
      rc = ::ftruncate(fd, offset + off_t(used));
    } while (rc < 0 && errno == EINTR);
    return rc < 0 ? Error("set direct-write file length") : Result{};
  }
  static Result ReadAll(int fd, char* data, size_t size) {
    while (size) {
      const auto n = ::read(fd, data, size);
      if (n < 0 && errno == EINTR) continue;
      if (n < 0) return Error("metadata read");
      if (!n) return Corrupt("truncated metadata");
      data += n;
      size -= n;
    }
    return {};
  }
};
}  // namespace kyte::v2::local
