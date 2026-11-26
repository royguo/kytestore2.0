#include "kytestore/request_context.h"

#include <cstdio>
#include <utility>

#include "kytestore/log.h"

namespace kytestore::tracing {
static thread_local Context::Lookup fiber_lookup = nullptr;
static thread_local Context* native_context = nullptr;
static thread_local kytestore_trace_options_t caller_trace{};
void Timings::Report(const char* code, const char* phase, uint64_t send_started) noexcept {
  if (finished || reported) return;
  const auto* ctx = Context::Current();
  if (!ctx || !ctx->trace.trace_id) return;
  const auto now = SystemUtil::MonotonicMicros(), total = now - started_us;
  // Division avoids overflow even when the wire threshold is UINT64_MAX.
  if (!ctx->trace.force_log && (!ctx->trace.max_timeout_ms || !total || (total - 1) / 1000 < ctx->trace.max_timeout_ms))
    return;
  reported = true;
  if (!logging::Enabled(logging::Level::WARNING)) return;
  char stages[768]{};
  size_t used = 0;
  for (size_t i = 0; i < us.size(); ++i) {
    const bool sending = i == size_t(Stage::Send) && send_started;
    if (!(touched & (uint32_t{1} << i)) && !sending) continue;
    const auto name = kStageNames[i];
    const int n = std::snprintf(stages + used, sizeof(stages) - used, " %.*s_us=%llu", int(name.size()), name.data(),
                                static_cast<unsigned long long>(us[i] + (sending ? now - send_started : 0)));
    if (n < 0 || size_t(n) >= sizeof(stages) - used) break;
    used += size_t(n);
  }
  char backend[192]{};
  if (backend_submissions)
    std::snprintf(backend, sizeof(backend),
                  " backend_submissions=%u backend_first_submit_mono_ns=%llu backend_last_callback_mono_ns=%llu "
                  "backend_callback_tid=%ld",
                  backend_submissions, static_cast<unsigned long long>(backend_first_submit_ns),
                  static_cast<unsigned long long>(backend_last_callback_ns), backend_callback_tid);
  LOG(WARNING,
      "%s operation=%.*s chunk=%llu tag=%llu source=%s offset=%llu length=%llu code=%s phase=%s max_timeout_ms=%llu "
      "start_mono_us=%llu total_us=%llu%s%s",
      ctx->trace.force_log ? "rpc_trace" : "rpc_slow", int(operation.size()), operation.data(),
      static_cast<unsigned long long>(ctx->chunk_id), static_cast<unsigned long long>(tag),
      internal ? "internal" : "sdk", static_cast<unsigned long long>(offset), static_cast<unsigned long long>(length),
      code, phase, static_cast<unsigned long long>(ctx->trace.max_timeout_ms),
      static_cast<unsigned long long>(started_us), static_cast<unsigned long long>(total), stages, backend);
}
Context* Context::Current() noexcept {
  if (fiber_lookup) {
    if (auto* context = fiber_lookup()) return context;
  }
  return native_context;
}
void Context::SetFiberLookup(Lookup fn) noexcept { fiber_lookup = fn; }
Context* Context::SetNative(Context* ctx) noexcept { return std::exchange(native_context, ctx); }
kytestore_trace_options_t Context::Options(const Context* current) noexcept {
  return current ? current->trace : caller_trace;
}
kytestore_trace_options_t Context::ExchangeCallerTrace(kytestore_trace_options_t options) noexcept {
  return std::exchange(caller_trace, options.trace_id ? options : kytestore_trace_options_t{});
}
}  // namespace kytestore::tracing
