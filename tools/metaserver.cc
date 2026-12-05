#include "metaserver/metaserver.h"

#include <csignal>
#include <iostream>

#include "../src/metaserver/blob_rpc.h"
#include "../src/metaserver/chunk_control.h"
#include "common/log.h"
#include "metaserver/sql_store.h"
#include "server_arguments.h"
#include "version.h"

int main(int argc, char** argv) {
  if (kytestore::tools::PrintVersion(argc, argv, "kytestore_metaserver")) return 0;
  using namespace kyte;
  using v2::MetaServerNetworkOptions;
  // A disconnected process log collector must leave catalog decisions and service availability intact.
  if (std::signal(SIGPIPE, SIG_IGN) == SIG_ERR) return 1;
  if (argc == 2 && std::string_view(argv[1]) == "--help") {
    std::cout << "Usage: kytestore_metaserver [serve | schema {apply|check}] [--config FILE.yml] "
                 "--rootserver-endpoints=host:port[,..] "
                 "[--listen=IPv4] [--advertise-address=IPv4] [--port=N] [--heartbeat-interval-seconds=N] "
                 "[--metastore-OP=value] [--rpc-workers=N] [--metrics-log-interval-seconds=N] "
                 "[--unit-capacity-bytes=N] [--redo-capacity-bytes=N] "
                 "[--session-lease-ms=N] [--placement-refresh-ms=N] [--missing-chunk-grace-ms=N] "
                 "[--writer-group-window=0..64] [--writer-group-disk-reuse=0|1] [--placement-preferred-percent=1..75] "
                 "[--placement-candidates-per-slot=2..16] "
                 "[--physical-max-inflight=N] [--physical-claim-workers=N] "
                 "[--physical-claim-lease-ms=N] [--creation-probe-max-attempts=N] "
                 "[--id-batch-size=N] [--id-low-watermark=N] "
                 "[--metadata-gc-interval-seconds=N] [--inventory-interval-seconds=N]\n       "
                 "kytestore_metaserver metrics --rootserver-endpoints=IPv4:port [--endpoint=IPv4:port]\n"
                 "Physical depth is in RPC packets per MS (default "
              << meta::ServiceOptions::kDefaultPhysicalInflight << ", range 1.."
              << meta::ServiceOptions::kMaxPhysicalInflight << "). Physical SQL claim workers default to "
              << meta::GroupClaimPolicy::kDefaultWorkers << " (range 1.." << meta::GroupClaimPolicy::kBuckets
              << ", capped by depth). Both settings take effect at startup.\nForeground RPC workers default to "
              << MetaServerNetworkOptions::kDefaultRpcWorkers << " (range 1.."
              << MetaServerNetworkOptions::kMaxRpcWorkers << ").\nPerformance summaries default to every "
              << MetaServerNetworkOptions::kDefaultMetricsLogIntervalSeconds << " seconds (range 0.."
              << MetaServerNetworkOptions::kMaxMetricsLogIntervalSeconds << ", 0 disables periodic logging).\n";
    return 0;
  }
  kytestore::tools::ServerArguments args;
  auto parsed = args.Parse("metaserver", argc, argv);
  if (!parsed.ok()) {
    std::cerr << parsed.message << '\n';
    return 2;
  }
  const auto command = args.command;
  if (command != "serve" && command != "schema" && command != "metrics") return 2;
  MetaServerNetworkOptions network;
  meta::ServiceOptions options;
  auto root_seeds = args.settings.Find("rootserver-endpoints", "KYTE_ROOTSERVER_ENDPOINTS");
  if (!root_seeds || !root::MembershipPolicy::ParseEndpoints(*root_seeds, network.rootserver_endpoints).ok() ||
      network.rootserver_endpoints.empty()) {
    std::cerr << "metaserver requires valid rootserver-endpoints\n";
    return 2;
  }
  std::vector<root::ChunkServerEndpoint> metric_targets;
  for (const auto& [key, value] : args.Options()) {
    uint64_t n = 0;
    if (key == "rootserver-endpoints" || key.starts_with("metastore-")) continue;
    if (command == "metrics" && key == "endpoint" &&
        root::MembershipPolicy::ParseEndpoints(value, metric_targets).ok() && metric_targets.size() == 1)
      continue;
    if (key == "listen")
      network.address = value;
    else if (key == "advertise-address")
      network.advertise_address = value;
    else if (!kytestore::SystemUtil::ParseUnsigned(value, n)) {
      std::cerr << "invalid MetaServer option: " << key << '\n';
      return 2;
    } else if (key == "port" && n <= UINT16_MAX)
      network.port = n;
    else if (key == "heartbeat-interval-seconds" && n && n <= root::LeasePolicy::kMaxIntervalSeconds)
      network.heartbeat_interval_seconds = n;
    else if (key == "rpc-workers") {
      if (!MetaServerNetworkOptions::ValidRpcWorkers(n)) {
        std::cerr << "rpc-workers must be between 1 and " << MetaServerNetworkOptions::kMaxRpcWorkers << '\n';
        return 2;
      }
      network.workers = n;
    } else if (key == "metrics-log-interval-seconds") {
      if (n > MetaServerNetworkOptions::kMaxMetricsLogIntervalSeconds) {
        std::cerr << "metrics-log-interval-seconds must be between 0 and "
                  << MetaServerNetworkOptions::kMaxMetricsLogIntervalSeconds << '\n';
        return 2;
      }
      network.metrics_log_interval_seconds = n;
    } else if (key == "metadata-gc-interval-seconds" && n && n <= meta::MetadataGc::kMaxIntervalSeconds)
      network.metadata_gc_interval_seconds = n;
    else if (key == "physical-claim-lease-ms" && n && n <= 86'400'000)
      options.claim_lease_us = n * 1000;
    else if (key == "inventory-interval-seconds" && n <= UINT32_MAX)
      options.inventory_interval_seconds = n;
    else if (key == "creation-probe-max-attempts" && n && n <= UINT32_MAX)
      options.creation_probe_max_attempts = n;
    else if (key == "writer-group-window" && n <= meta::GroupGrant::kMaxWindow)
      options.writer_group_window = n;
    else if (key == "writer-group-disk-reuse" && n <= 1)
      options.grant_placement.reuse_disks = n != 0;
    else if (key == "placement-preferred-percent" && n >= 1 && n <= 75)
      options.grant_placement.preferred_percent = n;
    else if (key == "placement-candidates-per-slot" && n >= 2 && n <= 16)
      options.grant_placement.candidates_per_slot = n;
    else if (key == "physical-claim-workers") {
      if (!n || n > meta::GroupClaimPolicy::kBuckets) {
        std::cerr << "physical-claim-workers must be between 1 and " << meta::GroupClaimPolicy::kBuckets << '\n';
        return 2;
      }
      options.physical_claim_workers = n;
    } else if (key == "physical-max-inflight" || key == "physical-workers") {
      if (!n || n > meta::ServiceOptions::kMaxPhysicalInflight) {
        std::cerr << "physical-max-inflight must be between 1 and " << meta::ServiceOptions::kMaxPhysicalInflight
                  << '\n';
        return 2;
      }
      options.physical_max_inflight = n;
    } else if (key == "id-batch-size" && n)
      options.id_batch_size = n;
    else if (key == "id-low-watermark")
      options.id_low_watermark = n;
    else if (key == "unit-capacity-bytes")
      options.unit_capacity = n;
    else if (key == "session-lease-ms" && n >= 3000 && n <= 86400000)
      options.session_lease_us = n * 1000;
    else if (key == "placement-refresh-ms" && n && n <= meta::ServiceOptions::kMaxPlacementRefreshUs / 1000)
      options.placement_refresh_us = n * 1000;
    else if (key == "missing-chunk-grace-ms" && n && n <= UINT64_MAX / 1000)
      options.missing_chunk_grace_us = n * 1000;
    else if (key == "redo-capacity-bytes")
      options.redo_capacity = n;
    else {
      std::cerr << "invalid MetaServer option: " << key << '\n';
      return 2;
    }
  }
  root::RootServerClient roots(network.rootserver_endpoints);
  if (command == "metrics") {
    root::ServiceDirectory view;
    auto discovery = roots.Discover(view);
    if (!discovery.ok()) {
      std::cerr << discovery.message << '\n';
      return 1;
    }
    if (metric_targets.empty()) metric_targets = view.metaservers;
    if (metric_targets.size() != 1) {
      std::cerr << "Select one registered MS with --endpoint\n";
      return 2;
    }
    std::string text;
    auto status = meta::BlobRpc::ReadWorkMetrics(view.namespace_id, metric_targets.front(), text);
    if (!status.ok()) {
      std::cerr << status.message << '\n';
      return 1;
    }
    std::cout << text;
    return 0;
  }
  v2::ControlPlaneOptions db;
  auto config = metastore::MetaStoreOptions::FromSettings(args.settings, db);
  if (!config.ok()) {
    std::cerr << config.message << '\n';
    return 2;
  }
  if (command == "schema") {
    const auto action = args.action;
    root::ServiceDirectory view;
    auto r = roots.Discover(view);
    if (!r.ok()) {
      std::cerr << r.message << '\n';
      return 1;
    }
    meta::SqlMetadataStore store(db, view.namespace_id);
    auto s = action == "apply" ? store.ApplySchema() : store.CheckSchema();
    if (!s.ok()) std::cerr << s.message << '\n';
    return s.ok() ? 0 : 1;
  }
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  if (pthread_sigmask(SIG_BLOCK, &signals, nullptr)) return 1;
  meta::ChunkControl chunks(roots, std::string(*root_seeds), options.PhysicalDepth());
  v2::MetaServer server;
  auto s = server.Initialize(db, network, chunks, options);
  if (s.ok()) s = server.Start();
  if (!s.ok()) {
    std::cerr << s.message << '\n';
    return 1;
  }
  std::cout << "listening " << network.address << ' ' << server.port() << std::endl;
  int received = 0;
  if (sigwait(&signals, &received)) return 1;
  server.Close();
  return 0;
}
