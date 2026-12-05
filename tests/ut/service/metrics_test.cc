#include "service/metrics.h"

#include <photon/photon.h>
#include <photon/thread/thread.h>
#include <snappy.h>

#include <bit>
#include <cassert>
#include <iostream>
#include <map>

#include "chunkserver/file_chunk_fs.h"
#include "protocol/openmetrics_counters.h"
#include "remote_write.pb.h"
#include "service/chunkserver_admin.h"
#include "service/maintenance_scheduler.h"
#include "transport/photon_chunk.h"
#include "ut/common/chunk_instance.h"

namespace kytestore::tests::metrics {
using namespace kyte::v2::local;
class MetricsTest {
 public:
  static void Encoding() {
    kyte::protocol::OpenMetricsCounters counters;
    counters.Family("calls");
    counters.Sample(0);
    counters.Sample(UINT64_MAX, {{"path", "all"}});
    assert(counters.Finish() ==
           "# TYPE calls counter\ncalls_total 0\ncalls_total{path=\"all\"} 18446744073709551615\n# EOF\n");
    MetricsOptions options;
    options.node = "node-1";
    MetricsSnapshot snapshot;
    std::fill_n(snapshot.disk_id.begin(), 32, 'd');
    std::fill_n(snapshot.node_id.begin(), 32, 'a');
    snapshot.timestamp_ms = 1700000000123;
    snapshot.start_time_ms = 1700000000000;
    snapshot.rpc.resources.request_dma_bytes = 1048576;
    snapshot.rpc.resources.request_dma_rejected = 7;
    snapshot.rpc.resources.queue_coverage = IoResourceMetrics::QueueCoverage::Spdk;
    snapshot.rpc.resources.io_wait.depth = 2;
    auto& retention = snapshot.maintenance.tasks[size_t(MaintenanceTask::Retention)];
    retention.interval_us = 30000000;
    retention.started = 3;
    retention.completed = 2;
    retention.failures = 1;
    retention.last_code = Code::kIoError;
    retention.started_at_us = 100;
    snapshot.monotonic_us = 600;
    retention.durations[0] = 2;
    snapshot.journal.removed_bytes = 8192;
    snapshot.journal.barrier_hold_us = 125000;
    snapshot.rpc.operations[2].requests = 3;
    snapshot.rpc.operations[2].bytes = 8192;
    auto& histogram = snapshot.rpc.operations[2].latency;
    histogram.Observe(1);
    histogram.Observe(100);
    histogram.Observe(9000000);
    const auto body = MetricsEncoder::RemoteWrite(snapshot, options);
    assert(body.size() < MetricsOptions::kMaxEncodedBytes);
    std::string decoded;
    assert(snappy::Uncompress(body.data(), body.size(), &decoded));
    prometheus::WriteRequest request;
    assert(request.ParseFromString(decoded));
    bool found = false, running = false, pruned = false, wait_reported = false;
    for (const auto& series : request.timeseries()) {
      std::map<std::string, std::string> labels;
      std::string previous;
      for (const auto& label : series.labels()) {
        assert(label.name() > previous);
        previous = label.name();
        labels[label.name()] = label.value();
      }
      assert(labels.at("disk_id") == std::string(32, 'd'));
      assert(labels.at("instance") == "node-1" && labels.at("job") == "kytestore_chunkserver");
      assert(series.samples_size() == 1 && series.samples(0).timestamp() == 1700000000123);
      if (labels.at("__name__") == "kytestore_chunkserver_request_dma_bytes")
        assert(series.samples(0).value() == 1048576);
      if (labels.at("__name__") == "kytestore_chunkserver_request_dma_rejected_total")
        assert(series.samples(0).value() == 7);
      if (labels.at("__name__") == "kytestore_chunkserver_maintenance_running_seconds" && labels["task"] == "retention")
        running = series.samples(0).value() == 0.0005;
      if (labels.at("__name__") == "kytestore_chunkserver_retention_removed_bytes_total")
        pruned = series.samples(0).value() == 8192;
      if (labels.at("__name__") == "kytestore_chunkserver_chunk_meta_checkpoint_barrier_hold_seconds")
        wait_reported = series.samples(0).value() == 0.125;
      if (labels.at("__name__") == "kytestore_chunkserver_queue_depth" && labels["queue"] == "io_wait")
        assert(series.samples(0).value() == 2);
      if (labels.at("__name__") == "kytestore_chunkserver_request_duration_seconds_bucket" &&
          labels["operation"] == "append") {
        if (labels.at("le") == "+Inf") {
          assert(series.samples(0).value() == 3);
          found = true;
        }
        if (labels.at("le") == "0.000100") assert(series.samples(0).value() == 2);
      }
    }
    assert(found && running && pruned && wait_reported && request.timeseries_size() < 586 + 3);
    const auto stale = MetricsEncoder::RemoteWrite(snapshot, options, true);
    assert(snappy::Uncompress(stale.data(), stale.size(), &decoded));
    assert(request.ParseFromString(decoded));
    for (const auto& series : request.timeseries())
      assert(std::bit_cast<uint64_t>(series.samples(0).value()) == uint64_t{0x7ff0000000000002});
    options.cluster = "quoted\"\\label";
    const auto text = MetricsEncoder::OpenMetrics(snapshot, options);
    assert(text.ends_with("# EOF\n"));
    assert(text.find("# TYPE kytestore_chunkserver_requests counter\n") != text.npos);
    assert(text.find("cluster=\"quoted\\\"\\\\label\"") != text.npos);
    assert(text.find("le=\"+Inf\"") != text.npos);
    // Append data counters are collected even when timing is disabled.
    snapshot.rpc.io[0].counters[size_t(IoCounter::WriteBytes)] = 4096;
    const auto unsampled = MetricsEncoder::OpenMetrics(snapshot, options);
    const auto counter = unsampled.find("kytestore_chunkserver_write_bytes_total{");
    assert(counter != unsampled.npos && unsampled.find("operation=\"append\"} 4096", counter) != unsampled.npos);
    options.node = std::string(128, 'n');
    options.cluster = std::string(128, 'c');
    assert(!MetricsEncoder::RemoteWrite(snapshot, options).empty());
    assert(!MetricsEncoder::OpenMetrics(snapshot, options).empty());
    options.cluster = std::string(128, '"');
    assert(!MetricsConfig::Validate(options).ok());
    options.cluster = std::string(64, '"');
    options.node = std::string(64, '\\');
    assert(MetricsConfig::Validate(options).ok());
    for (auto& r : snapshot.recovery.replicas) r = {UINT64_MAX, UINT64_MAX, UINT64_MAX, UINT64_MAX};
    for (auto& op : snapshot.rpc.operations) {
      op.requests = op.completed = op.failed = op.bytes = UINT64_MAX;
      op.latency.count = op.latency.sum_us = UINT64_MAX;
      op.latency.buckets = {};
      op.latency.buckets.back() = UINT64_MAX;
    }
    for (auto& op : snapshot.rpc.io) {
      op.counters.fill(UINT64_MAX);
      op.sampled_requests = UINT64_MAX;
      for (auto& h : op.stages) {
        h.count = h.sum_us = UINT64_MAX;
        h.buckets.back() = UINT64_MAX;
      }
    }
    snapshot.rpc.resources.blob_creates.limit = 32;
    snapshot.rpc.errors.fill(UINT64_MAX);
    for (auto& task : snapshot.maintenance.tasks) {
      task.interval_us = 30000000;
      task.completed = task.started = task.failures = UINT64_MAX;
      task.durations.back() = task.total_duration_us = UINT64_MAX;
    }
    assert(!MetricsEncoder::RemoteWrite(snapshot, options).empty());
    std::cout << "bounded exposition bytes=" << MetricsEncoder::OpenMetrics(snapshot, options).size() << '\n';
    options.node = std::string(128, 'n');
    options.cluster = std::string(128, 'c');
    const auto largest = MetricsEncoder::RemoteWrite(snapshot, options);
    assert(snappy::Uncompress(largest.data(), largest.size(), &decoded) && request.ParseFromString(decoded));
    // Bounded control RPC histograms (8 series each) and per-kind repair counters (4 each).
    // The scrub task exports 13 scheduler series plus nine counters. The shared
    // repair limiter adds one wait counter and one series per transfer role.
    constexpr size_t scrub_series = 13 + 9 + 1 + RepairTrafficStats::kNames.size();
    constexpr size_t heartbeat_series = 2 * 13;
    assert(size_t(request.timeseries_size()) <
           587 + 6 * 8 + kytestore::client::kRepairNames.size() * 4 + scrub_series + heartbeat_series);
    std::cout << "saturated series=" << request.timeseries_size() << " remote_write_bytes=" << decoded.size() << '\n';
    options.node = std::string(2048, 'n');
    bool rejected = false;
    try {
      MetricsEncoder::RemoteWrite(snapshot, options);
    } catch (const std::length_error&) {
      rejected = true;
    }
    assert(rejected);
    rejected = false;
    try {
      MetricsEncoder::OpenMetrics(snapshot, options);
    } catch (const std::length_error&) {
      rejected = true;
    }
    assert(rejected);
  }
  static void Reporter(const std::string& directory) {
    PhotonFileChunkFS fs(directory);
    assert(fs.Ready().ok());
    LocalChunkStore store(fs);
    PhotonChunkServerOptions rpc;
    rpc.metrics_sample_every = 1;
    PhotonChunkServer server(store, rpc);
    assert(server.Start().ok());
    MetricsOptions options;
    options.node = "unit";
    options.interval_seconds = 1;
    ChunkServerMetricsReporter reporter(server, options);
    MaintenanceScheduler scheduler;
    assert(
        scheduler
            .Start({{MaintenanceTask::Metrics, 1000000, [&](const std::atomic<bool>&) { return reporter.Collect(); }}})
            .ok());
    assert(!reporter.OpenMetrics());
    assert(reporter.Start(&scheduler).ok());
    assert(!reporter.Start().ok());
    ChunkServerAdminEndpoint endpoint(server, {}, &reporter);
    assert(endpoint.Execute("GET").find("metrics_interval_seconds=1") != std::string::npos);
    assert(endpoint.Execute("SET metrics_interval_seconds=3 max_control_qps=-2").starts_with("ERR"));
    assert(reporter.IntervalSeconds() == 1);
    assert(endpoint.Execute("SET max_control_qps=123 metrics_interval_seconds=0").starts_with("ERR"));
    assert(server.GetAdmissionConfig().control.max_qps != 123);
    assert(endpoint.Execute("SET metrics_interval_seconds=2").starts_with("OK"));
    assert(reporter.IntervalSeconds() == 2);
    assert(endpoint.Execute("SET metrics_interval_seconds=1").starts_with("OK"));
    assert(!reporter.SetIntervalSeconds(0).ok());
    assert(!reporter.SetIntervalSeconds(86401).ok());
    PhotonChunkClient client;
    assert(client.Connect("127.0.0.1", server.port()).ok());
    assert(client.Create(1).ok());
    assert(client.Create(1).code == Code::kAlreadyExists);
    assert(client.Append(1, kytestore::tests::ObservedUid(client, 1), 0, "metrics").ok());
    std::string result;
    assert(client.Read(1, 0, 7, result).ok() && result == "metrics");
    assert(client.Read(1, 7, 1, result).code == Code::kReadPastEnd);
    assert(client.Append(1, kytestore::tests::ObservedUid(client, 1), 0, "x").code == Code::kOffsetMismatch);
    photon::thread_usleep(1200000);
    const auto stats = server.GetMetricsSnapshot();
    assert(stats.operations[1].requests == 2 && stats.operations[1].completed == 2 && stats.operations[1].failed == 1);
    assert(stats.operations[2].bytes == 7 && stats.operations[3].bytes == 7);
    assert(stats.operations[3].latency.count == 2);
    assert(stats.io[0].sampled_requests == 2 && stats.io[1].sampled_requests == 2);
    assert(stats.io[0].counters[size_t(IoCounter::ReceiveBytes)] == 8);
    assert(stats.io[0].counters[size_t(IoCounter::WriteBytes)] == kPageBytes);
    assert(stats.io[0].stages[size_t(IoStage::BackendIo)].count == 1);
    assert(stats.io[0].stages[size_t(IoStage::IoResume)].count == 0);  // libaio has no callback hook.
    assert(stats.io[0].stages[size_t(IoStage::Chunk)].count == 1);
    assert(stats.resources.io_pending.peak >= 1 && stats.resources.io_pending.entered >= 1 &&
           !stats.resources.io_pending.depth);
    assert(!stats.resources.io_pending.oldest_us);
    assert(stats.io[1].counters[size_t(IoCounter::TailHits)] == 1);
    assert(stats.errors[static_cast<size_t>(Code::kReadPastEnd)] == 1);
    const auto text = reporter.OpenMetrics();
    assert(text && text->find("operation=\"append\"") != text->npos);
    assert(text->find("queue=\"io_pending\"") != text->npos && text->find("queue=\"io_wait\"") == text->npos &&
           text->find("queue=\"dma_wait\"") == text->npos && text->find("queue=\"io_resume\"") == text->npos);
    assert(!server.GetMetricsSnapshot(false).resources.disk_allocation && stats.resources.disk_allocation);
    assert(reporter.Stats().published >= 2 && reporter.Stats().attempts == 0);
    // Real budget exhaustion during background encoding must preserve owner/RPC
    // liveness and recover on the next interval, not kill the metrics worker.
    const auto budget = kytestore::memory::GetBudgetSnapshot();
    const auto failures = reporter.Stats().encode_failures;
    assert(kytestore::memory::SetBudgetLimit(budget.used + 1024));
    photon::thread_usleep(1200000);
    kytestore::memory::SetBudgetLimit(budget.limit);
    assert(reporter.Stats().encode_failures > failures);
    photon::thread_usleep(1200000);
    assert(reporter.OpenMetrics());
    client.Close();
    scheduler.Stop();
    reporter.Stop();
    reporter.Stop();
    assert(!reporter.OpenMetrics());
    // Startup errors release the worker and its explicit reservation.
    options.node.clear();
    ChunkServerMetricsReporter invalid(server, options);
    assert(!invalid.Start().ok());
    options.node = "unit";
    options.remote_write_url = "http://127.0.0.1:1/api/v1/write";
    options.bearer_token_file = directory + "/missing-token";
    ChunkServerMetricsReporter missing(server, options);
    assert(missing.Start().code == Code::kInvalidArgument);
    server.Stop();
  }
};
int Entry(int argc, char** argv) {
  assert(argc == 2);
  MetricsTest::Encoding();
  assert(photon::init(photon::INIT_EVENT_EPOLL, photon::INIT_IO_LIBAIO) == 0);
  MetricsTest::Reporter(argv[1]);
  photon::fini();
  std::cout << "PASS metrics protocol, histograms, stale markers, RPC counters, owner snapshots, logging, interval "
               "transactions and lifecycle\n";
  return 0;
}
}  // namespace kytestore::tests::metrics
