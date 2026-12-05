#pragma once
#include <functional>
#include <memory>

#include "service/metrics_types.h"

namespace kyte::v2::local {
class PhotonChunkServer;
class MaintenanceScheduler;
class MetricsEncoder {
 public:
  // Both formats traverse exactly the same metric definitions and labels.
  static std::string OpenMetrics(const MetricsSnapshot&, const MetricsOptions&);
  static std::string RemoteWrite(const MetricsSnapshot&, const MetricsOptions&, bool stale = false);
  static void LogSummary(const MetricsSnapshot&, const MetricsSnapshot&, const MetricsOptions&) noexcept;

 private:
  using Labels = std::initializer_list<std::pair<std::string_view, std::string_view>>;
  using Visitor = std::function<void(std::string_view, std::string_view, double, Labels)>;
  static void Visit(const MetricsSnapshot&, const Visitor&);
};
// Owner publishes fixed-size snapshots without waiting for network, logging or a
// mutex. One helper thread encodes, logs and sends; no server reference escapes.
class ChunkServerMetricsReporter {
 public:
  using Source = std::function<void(MetricsSnapshot&)>;
  ChunkServerMetricsReporter(PhotonChunkServer&, MetricsOptions, Source extra = {});
  ~ChunkServerMetricsReporter();
  Result Start(MaintenanceScheduler* scheduler = nullptr);
  void Stop();
  Result Collect();
  uint64_t TimeoutMs() const;
  void SetTimeoutMs(uint64_t ms);
  uint64_t IntervalSeconds() const;
  Result SetIntervalSeconds(uint64_t);
  std::shared_ptr<const std::string> OpenMetrics() const;
  MetricsReporterStats Stats() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
}  // namespace kyte::v2::local
