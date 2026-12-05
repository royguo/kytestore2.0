#include "dashboard_log.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <systemd/sd-journal.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <cstdlib>
#include <memory>
#include <vector>

namespace kyte::dashboard {
static LogPage Expired() { return {409, "Log history changed. Refresh to load the latest entries."}; }

LogPage ProcessLog::File(int fd, std::string_view before) {
  struct stat st {};
  if (fstat(fd, &st) || !S_ISREG(st.st_mode)) return {503, "The log source is not a readable regular file."};
  const std::string prefix = "f." + std::to_string(st.st_dev) + "." + std::to_string(st.st_ino) + ".";
  off_t end = st.st_size;
  if (!before.empty()) {
    if (!before.starts_with(prefix)) return Expired();
    before.remove_prefix(prefix.size());
    auto [tail, ec] = std::from_chars(before.data(), before.data() + before.size(), end);
    if (ec != std::errc{} || tail != before.end() || end < 0 || end > st.st_size) return Expired();
  }
  const off_t start = std::max<off_t>(0, end - static_cast<off_t>(kBytes));
  std::string data(static_cast<size_t>(end - start), '\0');
  size_t done = 0;
  while (done < data.size()) {
    auto n = pread(fd, data.data() + done, data.size() - done, start + done);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return Expired();
    done += n;
  }
  size_t first = data.size();
  for (size_t lines = 0; first && lines < kLines; ++lines) {
    size_t at = first - 1;
    if (data[at] == '\n' && !at) {
      first = 0;
      break;
    }
    if (data[at] == '\n') --at;
    auto nl = data.rfind('\n', at);
    first = nl == std::string::npos ? 0 : nl + 1;
  }
  bool clipped = false;
  if (start && first == 0) {
    auto nl = data.find('\n');
    if (nl != data.npos && nl + 1 < data.size())
      first = nl + 1;
    else
      clipped = true;
  }
  auto offset = start + static_cast<off_t>(first);
  return {200, data.substr(first), offset ? prefix + std::to_string(offset) : std::string{}, "file", clipped};
}
LogPage ProcessLog::Journal(std::string_view invocation, std::string_view before) {
  sd_journal* raw = nullptr;
  if (sd_journal_open(&raw, SD_JOURNAL_LOCAL_ONLY) < 0) return {503, "The service journal is unavailable."};
  std::unique_ptr<sd_journal, decltype(&sd_journal_close)> journal(raw, sd_journal_close);
  return JournalPage(raw, invocation, getpid(), before);
}
LogPage ProcessLog::JournalPage(sd_journal* raw, std::string_view invocation, uint64_t pid, std::string_view before) {
  const std::string scope = "_SYSTEMD_INVOCATION_ID=" + std::string(invocation);
  const std::string process = "_PID=" + std::to_string(pid);
  if (sd_journal_add_match(raw, scope.data(), scope.size()) < 0 ||
      sd_journal_add_match(raw, process.data(), process.size()) < 0 || sd_journal_set_data_threshold(raw, kBytes) < 0)
    return {503, "The service journal cannot be filtered."};
  if (before.empty()) {
    if (sd_journal_seek_tail(raw) < 0) return {503, "Cannot seek to the end of the service journal."};
  } else {
    if (!before.starts_with("j.")) return Expired();
    const std::string cursor(before.substr(2));
    if (sd_journal_seek_cursor(raw, cursor.c_str()) < 0 || sd_journal_next(raw) != 1 ||
        sd_journal_test_cursor(raw, cursor.c_str()) != 1)
      return Expired();
  }
  std::vector<std::string> lines;
  LogPage page{200, {}, {}, "journal"};
  size_t bytes = 0;
  int result;
  while ((result = sd_journal_previous(raw)) > 0) {
    if (lines.size() == kLines) break;
    const void* value = nullptr;
    size_t size = 0;
    if (sd_journal_get_data(raw, "MESSAGE", &value, &size) < 0 || size < 8)
      return {503, "Cannot read a journal message."};
    std::string_view message(static_cast<const char*>(value) + 8, size - 8);
    if (!lines.empty() && bytes + message.size() + 1 > kBytes) break;
    page.clipped |= message.size() >= kBytes - 1;
    lines.emplace_back(message.substr(0, kBytes - 1));
    bytes += lines.back().size() + 1;
    char* cursor = nullptr;
    if (sd_journal_get_cursor(raw, &cursor) < 0) return {503, "Cannot create a journal cursor."};
    std::unique_ptr<char, decltype(&std::free)> saved(cursor, std::free);
    page.before = "j." + std::string(cursor);
  }
  if (result < 0) return {503, "Cannot read the service journal."};
  if (!result) page.before.clear();
  page.text.reserve(bytes);
  for (auto it = lines.rbegin(); it != lines.rend(); ++it) page.text.append(*it).push_back('\n');
  return page;
}
LogPage ProcessLog::Read(const std::string& file, std::string_view before) {
  const bool automatic = file.empty();
  struct stat output {};
  if (!automatic || (!fstat(STDERR_FILENO, &output) && S_ISREG(output.st_mode))) {
    int fd = open(automatic ? "/proc/self/fd/2" : file.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
    if (fd < 0) return {503, "Cannot open the configured process log."};
    struct Close {
      int fd; /* Owned read descriptor. */
      ~Close() { close(fd); }
    } close_file{fd};
    return File(fd, before);
  }
  const char* id = std::getenv("INVOCATION_ID");
  if (id && std::string_view(id).size() == 32 &&
      std::string_view(id).find_first_not_of("0123456789abcdefABCDEF") == std::string_view::npos)
    return Journal(id, before);
  return {503,
          "Log history is unavailable. Redirect stderr to a regular file or run this process as a systemd service."};
}
}  // namespace kyte::dashboard
