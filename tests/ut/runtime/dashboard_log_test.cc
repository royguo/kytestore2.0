#include "common/dashboard_log.h"

#include <systemd/sd-journal.h>
#include <unistd.h>

#include <cassert>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>
namespace kytestore::tests {
int Command(std::vector<std::string> args);
namespace dashboard_log {
using kyte::dashboard::ProcessLog;
int Entry(int argc, char** argv) {
  assert(argc == 2);
  auto dir = std::filesystem::path(argv[1]);
  const auto log = dir / "process.log";
  {
    std::ofstream out(log);
    out << std::string(2 * ProcessLog::kBytes, 'x');
  }
  auto tail = ProcessLog::Read(log, "");
  assert(tail.code == 200 && tail.clipped && tail.text.size() == ProcessLog::kBytes);
  auto head = ProcessLog::Read(log, tail.before);
  assert(head.code == 200 && head.before.empty() && head.text + tail.text == std::string(2 * ProcessLog::kBytes, 'x'));
  {
    std::ofstream out(log);
    out << "new tail";
  }
  assert(ProcessLog::Read(log, tail.before).code == 409 && ProcessLog::Read(log, "").text == "new tail");
  const char* writer = std::getenv("KYTE_TEST_JOURNAL_REMOTE");
  if (!writer) writer = "/usr/lib/systemd/systemd-journal-remote";
  if (access(writer, X_OK)) return 0;
  // Two processes in one systemd service and one prior invocation share a real native journal.
  const std::string id(32, '1'), other(32, '2');
  auto input = dir / "records", journal = dir / "system.journal";
  {
    std::ofstream out(input);
    for (int i = 0; i < 110; ++i)
      for (int j = 0; j < 3; ++j) {
        const auto seq = 1000000 + 3 * i + j;
        out << "__REALTIME_TIMESTAMP=" << seq << "\n__MONOTONIC_TIMESTAMP=" << seq
            << "\n_BOOT_ID=" << std::string(32, 'b') << "\n_MACHINE_ID=" << std::string(32, 'a')
            << "\n_SYSTEMD_INVOCATION_ID=" << (j == 2 ? other : id) << "\n_PID=" << (j == 1 ? "91" : "90")
            << "\nMESSAGE=" << (j == 0 ? "own-" : "foreign-") << i << "\n\n";
      }
  }
  assert(Command({writer, "--split-mode=none", "--output=" + journal.string(), input.string()}) == 0);
  const auto path = journal.string();
  const char* files[] = {path.c_str(), nullptr};
  sd_journal* source = nullptr;
  assert(sd_journal_open_files(&source, files, 0) == 0);
  auto get = [&](std::string_view before) {
    sd_journal_flush_matches(source);
    return ProcessLog::JournalPage(source, id, 90, before);
  };
  auto latest = get("");
  assert(latest.code == 200 && latest.text.starts_with("own-10\n") && latest.text.ends_with("own-109\n") &&
         latest.text.find("foreign") == latest.text.npos);
  auto prior = get(latest.before);
  assert(prior.code == 200 && prior.before.empty() && prior.text.starts_with("own-0\n") &&
         prior.text.ends_with("own-9\n"));
  assert(get("j.invalid").code == 409);
  sd_journal_close(source);
  return 0;
}
}  // namespace dashboard_log
}  // namespace kytestore::tests
