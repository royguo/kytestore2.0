#pragma once
#include <array>
#include <string>
#include <string_view>
#include <type_traits>

#include "kyte/chunk_types.h"
#include "kyte/chunkserver_options.h"
#include "kyte/io_metrics.h"
#include "kyte/maintenance_types.h"
#include "kytestore/memory_budget.h"

namespace kyte::v2::local {
class MetricsConfig {
 public:
  static Result Validate(const MetricsOptions&);
  static bool ValidInterval(uint64_t seconds) noexcept {
    return seconds >= MetricsOptions::kMinIntervalSeconds && seconds <= MetricsOptions::kMaxIntervalSeconds;
  }
};
struct MetricsHistogram {
  // Disjoint buckets internally; encoders export cumulative Prometheus buckets.
  static constexpr std::array<uint64_t, 13> kBoundsUs = {10,    50,     100,    500,     1000,    5000,      10000,
                                                         50000, 100000, 500000, 1000000, 5000000, UINT64_MAX};
  std::array<uint64_t, kBoundsUs.size()> buckets{};
  uint64_t count = 0, sum_us = 0;
  void Observe(uint64_t us) noexcept {
    size_t i = 0;
    while (us > kBoundsUs[i]) ++i;
    ++buckets[i];
    ++count;
    sum_us += us;
  }
};
struct OperationMetrics {
  uint64_t requests = 0, completed = 0, failed = 0, bytes = 0;
  MetricsHistogram latency;
};
struct RpcMetricsSnapshot {
  static constexpr std::array<std::string_view, 17> kOperations = {
      "invalid",    "create", "append",        "read",         "sync",   "delete",       "trim",
      "info",       "",       "mark_readonly", "open_replica", "repair", "replica_info", "schedule_install",
      "quarantine", "seal",   "freeze"};
  static constexpr size_t kFreezeOperation = kOperations.size() - 1;
  static constexpr size_t kCodeCount = kytestore::client::kStatusCodeCount;
  std::array<OperationMetrics, kOperations.size()> operations{};
  std::array<uint64_t, kCodeCount> errors{};
  std::array<IoOperationMetrics, IoOperationMetrics::kOperations.size()> io{};
  std::array<uint64_t, kyte::kAdmissionDecisionNames.size()> admission_decisions{};
  uint64_t sample_every = PhotonChunkServerOptions::kDefaultMetricsSampleEvery;
  IoResourceMetrics resources;
  kytestore::metrics::QueueSnapshot writer_wait, repair_rpc;
  uint64_t repair_read_budget_rejections = 0;
  uint64_t connections = 0, connection_limit = 0, writer_chunks = 0;
  bool store_fenced = false;
};
struct MetricsReporterStats {
  uint64_t published = 0, snapshot_skips = 0, queue_skips = 0, encode_failures = 0;
  uint64_t attempts = 0, successes = 0, retries = 0, permanent_failures = 0, shutdown_drops = 0;
  uint64_t queued = 0, last_success_ms = 0, last_http_status = 0;
  uint64_t queued_peak = 0, oldest_queued_us = 0, snapshot_pending = 0, cached_snapshots = 0;
};
struct MetricsSnapshot {
  uint64_t sequence = 0, monotonic_us = 0, timestamp_ms = 0, start_time_ms = 0,
           interval_seconds = MetricsOptions::kDefaultIntervalSeconds;
  std::array<char, KYTESTORE_DISK_ID_MAX + 1> disk_id{};
  bool log_summary = true;
  RpcMetricsSnapshot rpc;
  RpcAdmissionStats transport;
  kyte::AdmissionSnapshot admission;
  kyte::AdmissionConfig admission_config;
  kytestore::memory::BudgetSnapshot memory;
  uint64_t metadata_records = 0, cached_tail_bytes = 0, chunk_journal_sn = 0;
  MaintenanceStats maintenance;
  RecoveryWorkStats recovery;
  JournalMaintenanceStats journal;
  BlobAuditStats blob_audit;
  Code chunk_meta_checkpoint_code = Code::kOk;
  MetricsReporterStats reporter;
};
static_assert(std::is_nothrow_copy_assignable_v<MetricsSnapshot>);
}  // namespace kyte::v2::local
