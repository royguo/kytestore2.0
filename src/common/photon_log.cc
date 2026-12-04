#include "kyte/photon_log.h"

#include <photon/common/alog.h>
#include <unistd.h>

#include "kytestore/log.h"

namespace kytestore::logging {
class PhotonLogOutput final : public ILogOutput {
 public:
  PhotonLogOutput() : output_(log_output) {
    if (output_ == log_output_stderr || output_ == log_output_stdout) log_output = this;
  }
  void write(int severity, const char* begin, const char* end) override {
    const auto level = severity >= ALOG_ERROR ? Level::ERROR : severity == ALOG_WARN ? Level::WARNING : Level::INFO;
    if (Enabled(level)) Write(level, "photon", 0, "%.*s", int(end - begin), begin);
  }
  int get_log_file_fd() override { return STDERR_FILENO; }
  uint64_t get_throttle() override { return output_->get_throttle(); }
  uint64_t set_throttle(uint64_t value) override { return output_->set_throttle(value); }
  void destruct() override {}
  ILogOutput* const output_;
};
void PhotonLog::Install() { static PhotonLogOutput output; }
}  // namespace kytestore::logging
