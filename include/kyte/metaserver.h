#pragma once
#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>

#include "kyte/config.h"
#include "kyte/lifecycle.h"
#include "kyte/meta/service.h"
#include "kyte/protocol/control_listener.h"
#include "kyte/root/client.h"

namespace kyte::v2 {
struct MetaServerNetworkOptions {
  std::vector<root::ChunkServerEndpoint> rootserver_endpoints;  // RootServer discovery seeds.
  std::string address = "127.0.0.1";                            // Listen address for the MS service.
  uint16_t port = 9800;                                         // TCP port for the MS service.
  unsigned metadata_gc_interval_seconds = meta::MetadataGc::kDefaultIntervalSeconds;  // Idle wake interval in seconds.
  std::string metadata_audit_file = "kytestore-ms-audit.log";  // Durable append-only deletion log on this MS host.
  unsigned workers = 4;                                        // Control request worker count.
  uint64_t heartbeat_interval_seconds =
      root::LeasePolicy::kDefaultIntervalSeconds;  // Service publication period in seconds.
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
  // An injected store is useful to an embedded host. Otherwise the verified MySQL schema is used.
  Status Initialize(const ControlPlaneOptions&, const MetaServerNetworkOptions&, meta::ChunkControlClient&,
                    meta::ServiceOptions = {}, meta::MetadataStore* store = nullptr);
  meta::Service* Api() noexcept;
  uint16_t port() const noexcept { return listener_.port(); }
  root::Result ListLiveDisks(const root::DiskPage&, std::vector<root::LiveDisk>&,
                             uint64_t timeout_us = UINT64_MAX) const;
  Status Start();
  void Stop() noexcept;
  void Close() noexcept;
  ModuleState state() const noexcept;

 private:
  Status Configure(const ControlPlaneOptions&, root::RootService&, meta::ChunkControlClient&, meta::ServiceOptions,
                   meta::MetadataStore*);
  root::Result Bind();
  void RunMembershipLoop();
  void RunMaintenanceLoop(bool physical);
  void RunGcLoop();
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
  root::MetaServerReport report_;
  std::thread membership_thread_, scheduler_, physical_worker_, gc_worker_;
  std::mutex stop_mutex_;
  std::condition_variable stop_cv_;
  std::atomic<bool> stopping_{false};
};
}  // namespace kyte::v2
