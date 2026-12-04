#include <iomanip>
#include <locale>
#include <sstream>
#include <stdexcept>

#include "kytestore/client/metrics.h"

namespace kytestore::client {
std::string ClientMetrics::OpenMetrics(const ClientMetricsSnapshot& s) {
  std::ostringstream out;
  out.imbue(std::locale::classic());
  out << std::setprecision(17);
  const auto scalar = [&](const char* name, const char* type, double value) {
    out << "# TYPE kytestore_client_" << name << ' ' << type << '\n';
    out << "kytestore_client_" << name << (std::string_view(type) == "counter" ? "_total" : "") << ' ' << value << '\n';
  };
  scalar("sample_every", "gauge", s.sample_every);
  scalar("queued_requests", "gauge", s.queued);
  scalar("queue_peak_requests", "gauge", s.queue_peak);
  scalar("queued_bytes", "gauge", s.queued_bytes);
  scalar("oldest_queued_seconds", "gauge", s.oldest_queued_us / 1000000.0);
  scalar("writer_blocked_requests", "gauge", s.writer_blocked);
  scalar("completing_requests", "gauge", s.completing);
  scalar("inflight_peak_bytes", "gauge", s.inflight_bytes_peak);
  scalar("preparing_requests", "gauge", s.preparing);
  scalar("executing_requests", "gauge", s.executing);
  scalar("inflight_requests", "gauge", s.inflight);
  scalar("inflight_peak_requests", "gauge", s.inflight_peak);
  scalar("inflight_bytes", "gauge", s.inflight_bytes);
  scalar("request_limit", "gauge", s.request_limit);
  scalar("byte_limit", "gauge", s.byte_limit);
  scalar("channels", "gauge", s.channels);
  scalar("active_channels", "gauge", s.active_channels);
  scalar("peak_channels", "gauge", s.peak_channels);
  scalar("retired_channels", "gauge", s.retired_channels);
  scalar("request_rejections", "counter", s.rejected_requests);
  scalar("byte_rejections", "counter", s.rejected_bytes);
  scalar("queue_expirations", "counter", s.queue_expired);
  // Keep each OpenMetrics family contiguous, including across both operations.
  using Metrics = kytestore_client_operation_metrics_t;
  const auto counter = [&](const char* name, uint64_t Metrics::*field) {
    out << "# TYPE kytestore_client_" << name << " counter\n";
    for (size_t op = 0; op < kOperations.size(); ++op)
      out << "kytestore_client_" << name << "_total{operation=\"" << kOperations[op] << "\"} "
          << s.operations[op].*field << '\n';
  };
  counter("requests", &Metrics::requests);
  counter("completed", &Metrics::completed);
  counter("failed", &Metrics::failed);
  counter("sampled_requests", &Metrics::sampled_requests);
  counter("groups", &Metrics::groups);
  counter("sampled_groups", &Metrics::sampled_groups);
  counter("fragments", &Metrics::fragments);
  const auto histogram = [&](const char* name, const auto& stages, bool group) {
    out << "# TYPE kytestore_client_" << name << " histogram\n";
    for (size_t op = 0; op < kOperations.size(); ++op)
      for (size_t i = 0; i < stages.size(); ++i) {
        const auto& h = group ? s.operations[op].group[i] : s.operations[op].request[i];
        uint64_t count = 0;
        for (size_t b = 0; b < kBoundsUs.size(); ++b) {
          count += h.buckets[b];
          out << "kytestore_client_" << name << "_bucket{operation=\"" << kOperations[op] << "\",stage=\"" << stages[i]
              << "\",le=\"";
          if (kBoundsUs[b] == UINT64_MAX)
            out << "+Inf";
          else
            out << kBoundsUs[b] / 1000000.0;
          out << "\"} " << count << '\n';
        }
        out << "kytestore_client_" << name << "_count{operation=\"" << kOperations[op] << "\",stage=\"" << stages[i]
            << "\"} " << h.count << '\n';
        out << "kytestore_client_" << name << "_sum{operation=\"" << kOperations[op] << "\",stage=\"" << stages[i]
            << "\"} " << h.sum_us / 1000000.0 << '\n';
      }
  };
  histogram("request_stage_duration_seconds", kRequestStages, false);
  histogram("group_stage_duration_seconds", kGroupStages, true);
  out << "# EOF\n";
  auto text = out.str();
  if (text.size() + 1 > KYTESTORE_CLIENT_METRICS_TEXT_CAPACITY)
    throw std::length_error("client metrics exceed bounded text size");
  return text;
}
}  // namespace kytestore::client
