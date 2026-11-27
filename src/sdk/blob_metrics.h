#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <string>
#include <string_view>

#include "kyte/protocol/openmetrics_counters.h"
#include "kytestore/memory/instance_budget.h"

namespace kytestore::blob {
// Per-instance counters. Read routes count extents; batching counts original application requests.
class BlobMetrics {
 public:
  enum Route { Direct, Alternate, EcFull, EcTail };
  enum Refresh { EndOfFile, StaleSource, SourcesExhausted };
  void Served(Route route) noexcept { routes_[route].fetch_add(1, std::memory_order_relaxed); }
  void Refreshed(Refresh reason) noexcept { refreshes_[reason].fetch_add(1, std::memory_order_relaxed); }
  void WriteRefresh() noexcept { write_refreshes_.fetch_add(1, std::memory_order_relaxed); }
  void SkipWriteRefresh() noexcept { skipped_write_refreshes_.fetch_add(1, std::memory_order_relaxed); }
  enum DiskEvent { Open, Skip, ProbeStarted, Recovered, CheckSent, CheckFailed };
  void Disk(DiskEvent event) noexcept { disk_[event].fetch_add(1, std::memory_order_relaxed); }
  void JoinedRefresh() noexcept { refresh_joins_.fetch_add(1, std::memory_order_relaxed); }
  void Failed() noexcept { failures_.fetch_add(1, std::memory_order_relaxed); }

  void CooldownSkip() noexcept { skips_.fetch_add(1, std::memory_order_relaxed); }
  void Probe() noexcept { probes_.fetch_add(1, std::memory_order_relaxed); }

  void DigestMismatch() noexcept { digest_mismatches_.fetch_add(1, std::memory_order_relaxed); }
  void OpenedDisk() noexcept { connects_.fetch_add(1, std::memory_order_relaxed); }
  void ReadGroups(size_t count) noexcept { groups_.fetch_add(count, std::memory_order_relaxed); }
  void Batched(bool append, size_t count) noexcept { batched_[append].fetch_add(count, std::memory_order_relaxed); }

  template <class NetworkStats>
  std::string OpenMetrics(const memory::InstanceBudget& memory, NetworkStats network) const {
    kyte::protocol::OpenMetricsCounters out;
    out.Gauge("kytestore_sdk_blob_io_threads", network.threads);
    out.Gauge("kytestore_sdk_blob_inflight_rpcs", network.active);
    out.Gauge("kytestore_sdk_blob_inflight_rpcs_peak", network.peak);
    out.Gauge("kytestore_sdk_blob_inflight_rpcs_limit", network.limit);
    constexpr std::array routes{"direct", "alternate", "ec_full", "ec_tail"};
    constexpr std::array reasons{"eof", "stale_source", "sources_exhausted"};
    out.Family("kytestore_sdk_blob_read_extents");
    for (size_t i = 0; i < routes.size(); ++i)
      out.Sample(routes_[i].load(std::memory_order_relaxed), {{"route", routes[i]}});
    out.Family("kytestore_sdk_blob_read_map_refreshes");
    for (size_t i = 0; i < reasons.size(); ++i)
      out.Sample(refreshes_[i].load(std::memory_order_relaxed), {{"reason", reasons[i]}});
    out.Family("kytestore_sdk_blob_append_failure_map_refreshes");
    out.Sample(write_refreshes_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_append_failure_map_refresh_skips");
    out.Sample(skipped_write_refreshes_.load(std::memory_order_relaxed));
    constexpr std::array disk_events{"cooldown_open", "skip", "probe", "recovered", "check_sent", "check_failed"};
    out.Family("kytestore_sdk_blob_disk_events");
    for (size_t i = 0; i < disk_events.size(); ++i)
      out.Sample(disk_[i].load(std::memory_order_relaxed), {{"event", disk_events[i]}});
    out.Family("kytestore_sdk_blob_read_map_refresh_joins");
    out.Sample(refresh_joins_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_read_failures");
    out.Sample(failures_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_read_source_events");
    out.Sample(skips_.load(std::memory_order_relaxed), {{"event", "cooldown_skip"}});
    out.Sample(probes_.load(std::memory_order_relaxed), {{"event", "probe"}});
    out.Family("kytestore_sdk_blob_uaw_digest_mismatches");
    out.Sample(digest_mismatches_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_disk_connections");
    out.Sample(connects_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_parallel_read_groups");
    out.Sample(groups_.load(std::memory_order_relaxed));
    out.Family("kytestore_sdk_blob_batched_requests");
    out.Sample(batched_[0].load(std::memory_order_relaxed), {{"operation", "pread"}});
    out.Sample(batched_[1].load(std::memory_order_relaxed), {{"operation", "append"}});
    out.Family("kytestore_sdk_blob_memory_rejections");
    out.Sample(memory.Rejections());
    out.Gauge("kytestore_sdk_blob_memory_reserved_bytes", memory.Used());
    out.Gauge("kytestore_sdk_blob_memory_limit_bytes", memory.Limit());
    return out.Finish();
  }

 private:
  std::array<std::atomic<uint64_t>, 4> routes_{};
  std::array<std::atomic<uint64_t>, 3> refreshes_{};
  std::array<std::atomic<uint64_t>, CheckFailed + 1> disk_{};
  std::atomic<uint64_t> refresh_joins_{}, write_refreshes_{}, skipped_write_refreshes_{};
  std::array<std::atomic<uint64_t>, 2> batched_{};
  std::atomic<uint64_t> connects_{}, groups_{}, digest_mismatches_{};
  std::atomic<uint64_t> failures_{}, skips_{}, probes_{};
};
}  // namespace kytestore::blob
