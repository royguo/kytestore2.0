#include "kytestore/log.h"

#include <algorithm>
#include <cerrno>
#include <cstdarg>
#include <cstdio>
#include <cstring>
#include <mutex>

#include "kytestore/request_context.h"
#include "kytestore/system_util.h"

namespace kytestore::logging {
static std::mutex identity_mutex;
static char process_node[KYTESTORE_NODE_ID_MAX + 1] = "-";
static char process_disk[KYTESTORE_DISK_ID_MAX + 1] = "-";
void SetProcessIdentity(std::string_view node, std::string_view disk) noexcept {
  std::lock_guard lock(identity_mutex);
  if (node.empty()) node = "-";
  if (disk.empty()) disk = "-";
  process_node[node.copy(process_node, sizeof(process_node) - 1)] = 0;
  process_disk[disk.copy(process_disk, sizeof(process_disk) - 1)] = 0;
}
static constinit std::atomic<Level> threshold{Level::INFO};
void SetLevel(Level level) noexcept { threshold.store(level, std::memory_order_relaxed); }
bool Enabled(Level level) noexcept { return level >= threshold.load(std::memory_order_relaxed) && level != Level::OFF; }
uint64_t MonotonicNs() noexcept { return SystemUtil::MonotonicNanos(); }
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
  std::unique_lock lock(identity_mutex, std::defer_lock);
  if (node.empty() || disk.empty()) {
    lock.lock();
    if (node.empty()) node = process_node;
    if (disk.empty()) disk = process_disk;
  }
  char trace[48]{};
  const auto trace_id = tracing::Context::Options(ctx).trace_id;
  if (trace_id) std::snprintf(trace, sizeof(trace), " trace_id=%llu", static_cast<unsigned long long>(trace_id));
  int prefix =
      std::snprintf(message, sizeof(message), "[%s %llu ms %s:%d] node_id=%.*s disk_id=%.*s unique_id=%llu%s ", name,
                    static_cast<unsigned long long>(MonotonicNs() / 1000000), basename, line, int(node.size()),
                    node.data(), int(disk.size()), disk.data(),
                    static_cast<unsigned long long>(fields.unique_id.value_or(ctx ? ctx->unique_id : 0)), trace);
  if (lock.owns_lock()) lock.unlock();
  if (prefix < 0) {
    errno = saved_errno;
    return;
  }
  const size_t start = std::min<size_t>(prefix, sizeof(message) - 2);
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
