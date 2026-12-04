#include "kytestore/common/log.h"

#include <algorithm>
#include <cerrno>
#include <cstdarg>
#include <cstdio>
#include <cstring>
#include <mutex>

#include "kytestore/common/system_util.h"
#include "kytestore/common/text.h"
#include "kytestore/request_context.h"

namespace kytestore::logging {
static std::mutex identity_mutex;
static char process_node[KYTESTORE_NODE_ID_MAX + 1] = "-";
static char process_disk[KYTESTORE_DISK_ID_MAX + 1] = "-";
void SetProcessIdentity(std::string_view node, std::string_view disk) noexcept {
  std::lock_guard lock(identity_mutex);
  if (node.empty()) node = "-";
  if (disk.empty()) disk = "-";
  text::CopyCString(process_node, {node});
  text::CopyCString(process_disk, {disk});
}
static constinit std::atomic<Level> threshold{Level::INFO};
void SetLevel(Level level) noexcept { threshold.store(level, std::memory_order_relaxed); }
bool Enabled(Level level) noexcept { return level >= threshold.load(std::memory_order_relaxed) && level != Level::OFF; }
void WriteV(Level level, const char* file, int line, const Fields& fields, const char* format, va_list args) noexcept {
  const int saved_errno = errno;
  char message[2048];
  const auto* basename = std::strrchr(file, '/');
  basename = basename ? basename + 1 : file;
  const char* name = level == Level::ERROR ? "ERROR" : level == Level::WARNING ? "WARNING" : "INFO";
  const auto* ctx = tracing::Context::Current();
  auto node = ctx ? ctx->node_id : std::string_view{};
  auto disk = ctx ? ctx->disk_id : std::string_view{};
  if (!fields.node_id.empty()) node = fields.node_id;
  if (!fields.disk_id.empty()) disk = fields.disk_id;
  // Reserve the final newline and the temporary C terminator used by vsnprintf.
  text::Writer prefix(std::span{message}.first(sizeof(message) - 2));
  prefix.Append('[');
  prefix.Append(name);
  prefix.Append(' ');
  prefix.Decimal(SystemUtil::MonotonicMillis());
  prefix.Append(" ms ");
  prefix.Append(basename);
  prefix.Append(':');
  prefix.Decimal(line);
  prefix.Append("] node_id=");
  {
    // The process defaults can be replaced concurrently. Hold the lock only while copying borrowed identities.
    std::unique_lock lock(identity_mutex, std::defer_lock);
    if (node.empty() || disk.empty()) {
      lock.lock();
      if (node.empty()) node = {process_node, sizeof(process_node)};
      if (disk.empty()) disk = {process_disk, sizeof(process_disk)};
    }
    prefix.Append(text::CStringView(node));
    prefix.Append(" disk_id=");
    prefix.Append(text::CStringView(disk));
  }
  prefix.Append(" unique_id=");
  prefix.Decimal(fields.unique_id.value_or(ctx ? ctx->unique_id : 0));
  if (auto trace = tracing::Context::Options(ctx).trace_id) {
    prefix.Append(" trace_id=");
    prefix.Decimal(trace);
  }
  prefix.Append(' ');
  const size_t start = prefix.Size();
  const int n = std::vsnprintf(message + start, sizeof(message) - start - 1, format, args);
  const size_t size = start + (n < 0 ? 0 : std::min<size_t>(n, sizeof(message) - start - 2));
  // Node and disk identifiers appear in the prefix and may also contain line breaks.
  for (size_t i = 0; i < size; ++i)
    if (message[i] == '\n' || message[i] == '\r') message[i] = ' ';
  message[size] = '\n';
  std::fwrite(message, 1, size + 1, stderr);  // One bounded write; only elected callers reach it.
  errno = saved_errno;
}
void Write(Level level, const char* file, int line, const Fields& fields, const char* format, ...) noexcept {
  va_list args;
  va_start(args, format);
  WriteV(level, file, line, fields, format, args);
  va_end(args);
}
void Write(Level level, const char* file, int line, const char* format, ...) noexcept {
  va_list args;
  va_start(args, format);
  WriteV(level, file, line, {}, format, args);
  va_end(args);
}
}  // namespace kytestore::logging
