#pragma once
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>

#include "client/root_client.h"
#include "common/config.h"
#include "common/dashboard.h"
#include "common/lifecycle.h"
#include "metaserver/foreground_rpc_metrics.h"
#include "metaserver/service.h"
#include "protocol/control_listener.h"

namespace kyte::v2 {
struct MetaServerNetworkOptions {
  static constexpr unsigned kDefaultRpcWorkers = 8;
  static constexpr unsigned kMaxRpcWorkers = 128;
  static constexpr unsigned kDefaultMetricsLogIntervalSeconds = 30;
  static constexpr unsigned kMaxMetricsLogIntervalSeconds = 86400;

  static constexpr bool ValidRpcWorkers(uint64_t value) { return value > 0 && value <= kMaxRpcWorkers; }

  dashboard::Options dashboard;                                 // Optional read-only process diagnostics listener.
  std::vector<root::ChunkServerEndpoint> rootserver_endpoints;  // RootServer discovery seeds.
  std::string address = "127.0.0.1";                            // Listen address for the MS service.
  uint16_t port = 9800;                                         // TCP port for the MS service.
  unsigned metadata_gc_interval_seconds = meta::MetadataGc::kDefaultIntervalSeconds;  // Idle wake interval in seconds.
  unsigned workers = kDefaultRpcWorkers;  // Foreground RPC handler threads per MS listener.
  // Period in seconds for publishing this service to RootServer.
  uint64_t heartbeat_interval_seconds = root::LeasePolicy::kDefaultIntervalSeconds;
  unsigned metrics_log_interval_seconds = kDefaultMetricsLogIntervalSeconds;  // Seconds between summaries, 0 disables.
  std::string advertise_address;  // IPv4 address published to RS. Empty uses the listener address.
};

// Injected dependencies outlive the host. Network hosts resolve their namespace before opening a store.
class MetaServer {
 public:
  MetaServer() = default;
  ~MetaServer();
  MetaServer(const MetaServer&) = delete;
  MetaServer& operator=(const MetaServer&) = delete;
  Status Initialize(const ControlPlaneOptions&, std::vector<root::ChunkServerEndpoint> roots = {});
  Status Initialize(const ControlPlaneOptions&, meta::MetadataStore&, root::RootService&, meta::ChunkControlClient&,
                    meta::ServiceOptions);
#ifdef KYTE_META_SQL
  Status Initialize(const ControlPlaneOptions&, root::RootService&, meta::ChunkControlClient&, meta::ServiceOptions);
#endif
  // An embedded host can inject its store. Network hosts verify the configured metastore schema before serving.
  Status Initialize(const ControlPlaneOptions&, const MetaServerNetworkOptions&, meta::ChunkControlClient&,
                    meta::ServiceOptions = {}, meta::MetadataStore* store = nullptr);
  meta::Service* Api() noexcept;
  uint16_t port() const noexcept { return listener_.port(); }
  root::Result ListLiveDisks(const root::DiskPage&, std::vector<root::LiveDisk>&,
                             uint64_t timeout_us = UINT64_MAX) const;
  Status Start();
  void SetDashboardRoute(std::string route);
  void Observe(dashboard::Sample&, std::string& phase, std::string& metrics) const;
  void Stop() noexcept;
  void Close() noexcept;
  ModuleState state() const noexcept;

 private:
  Status Configure(const ControlPlaneOptions&, root::RootService&, meta::ChunkControlClient&, meta::ServiceOptions,
                   meta::MetadataStore*);
  root::Result Bind();
  void RunMembershipLoop();
  bool WaitForMaintenanceTick(std::chrono::milliseconds delay = std::chrono::seconds(1));
  void RunCatalogLoop();
  void RunPhysicalLoop();
  void RunGcLoop();
  void RunInventoryLoop();
  void Handle(int fd);
  Lifecycle lifecycle_;
  ControlPlaneOptions config_;
  std::optional<MetaServerNetworkOptions> network_;
  meta::ServiceOptions settings_;
  uint64_t namespace_id_ = 0;
  std::unique_ptr<root::RootServerClient> root_;
  root::RootService* membership_ = nullptr;
  meta::ChunkControlClient* chunks_ = nullptr;
  meta::MetadataStore* storage_ = nullptr;
  std::unique_ptr<meta::MetadataStore> store_;
  std::unique_ptr<meta::Service> api_;
  std::atomic<meta::Service*> ready_{nullptr};
  protocol::ControlListener listener_;
  meta::ForegroundRpcMetrics rpc_metrics_;
  root::ControlServiceReport report_;
  std::thread membership_thread_, scheduler_, physical_worker_, gc_worker_, inventory_worker_;
  std::string dashboard_route_;  // Current listener advertisement, guarded by stop_mutex_.
  std::mutex stop_mutex_;
  std::condition_variable stop_cv_;
  std::atomic<bool> stopping_{false};
};
}  // namespace kyte::v2
