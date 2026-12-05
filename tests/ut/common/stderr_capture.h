#pragma once

#include <unistd.h>

#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <utility>

namespace kytestore::tests {
// Capture the process logger inside one isolated UT case. Restore stderr before asserting on the captured text.
class StderrCapture {
 public:
  StderrCapture() {
    auto path = (std::filesystem::temp_directory_path() / "kytestore-log-XXXXXX").string();
    const int fd = ::mkstemp(path.data());
    assert(fd >= 0 && ::unlink(path.c_str()) == 0);
    file_ = ::fdopen(fd, "w+");
    std::fflush(stderr);
    saved_ = ::dup(STDERR_FILENO);
    assert(file_ && saved_ >= 0 && ::dup2(fd, STDERR_FILENO) >= 0);
  }
  ~StderrCapture() {
    Restore();
    std::fclose(file_);
  }
  StderrCapture(const StderrCapture&) = delete;
  StderrCapture& operator=(const StderrCapture&) = delete;
  std::string Finish() {
    Restore();
    std::rewind(file_);
    std::string text;
    char buffer[4096];
    while (const auto n = std::fread(buffer, 1, sizeof(buffer), file_)) text.append(buffer, n);
    assert(std::feof(file_));
    return text;
  }

 private:
  void Restore() {
    if (saved_ < 0) return;
    std::fflush(stderr);
    assert(::dup2(saved_, STDERR_FILENO) >= 0);
    ::close(std::exchange(saved_, -1));
  }
  FILE* file_;
  int saved_;
};
}  // namespace kytestore::tests
