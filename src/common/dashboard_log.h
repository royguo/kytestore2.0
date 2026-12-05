#pragma once
#include <cstdint>
#include <string>
#include <string_view>
struct sd_journal;
namespace kyte::dashboard {
struct LogPage {
  int code = 200;        // HTTP status, including 409 for an expired history cursor.
  std::string text;      // Rows in chronological order, or an operator-readable error.
  std::string before;    // Exclusive cursor for the next older page. Empty at the beginning.
  std::string source;    // Transport that supplied the records.
  bool clipped = false;  // At least one line exceeded the bounded read window.
};
class ProcessLog {
 public:
  static constexpr size_t kLines = 100, kBytes = 64 * 1024;
  // Read a borrowed native journal for exactly one process invocation. The caller owns the journal handle.
  static LogPage JournalPage(sd_journal* journal, std::string_view invocation, uint64_t pid, std::string_view before);
  static LogPage Read(const std::string& file, std::string_view before);

 private:
  static LogPage File(int fd, std::string_view before);
  static LogPage Journal(std::string_view invocation, std::string_view before);
};
}  // namespace kyte::dashboard
