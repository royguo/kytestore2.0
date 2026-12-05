#pragma once

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <vector>

#include "common/config.h"
#include "common/dashboard.h"
#include "common/lifecycle.h"
#include "protocol/control_listener.h"
#include "rootserver/consul.h"
#include "rootserver/store.h"

namespace kyte::v2 {
struct RootServerOptions {
  dashboard::Options dashboard;              // Optional read-only process diagnostics listener.
  ControlPlaneOptions metastore;             // Backend connection and schema settings.
  uint64_t cluster_id = 0;                   // Configured cluster identity scoping shared storage.
  std::string listen_address = "127.0.0.1";  // Address to bind for RS RPCs.
  uint16_t port = 9700;                      // RS listening port.
  unsigned workers = 4;                      // Control worker count.
  root::ConsulRegistration discovery;        // Optional operator-facing service registry for this RS instance.
  std::string disk_admin_token_file;         // File with the operator credential; empty disables disk policy RPCs.
  static constexpr unsigned kMaxWorkers = 128;
  static constexpr unsigned kDependencyRetryMaxMs = 3000;
  static constexpr uint64_t kFrameTimeoutUs = 3000000;
};
// The supervisor serializes lifecycle calls. Workers share only the durable store and listener.
class RootServer {
 public:
  ~RootServer();
  RootServer() = default;
  RootServer(const RootServer&) = delete;
  RootServer& operator=(const RootServer&) = delete;
  Status Initialize(const RootServerOptions&);
  Status Start();
  // The host takes ownership of an embedded membership store and applies the same readiness checks.
  Status Start(std::unique_ptr<root::RootStore> store);
  void SetDashboardRoute(std::string route);
  void Observe(dashboard::Sample&, std::string& phase, std::string& metrics) const;
  void Stop() noexcept;
  void Close() noexcept;
  ModuleState state() const noexcept { return lifecycle_.state(); }
  uint16_t port() const noexcept { return listener_.port(); }

 private:
  void AwaitStore();
  void PublishRegistration();
  void Handle(int fd, unsigned worker);
  void StopListener() noexcept;
  Lifecycle lifecycle_;
  std::string disk_admin_token_;
  RootServerOptions options_;
  std::unique_ptr<root::RootStore> store_;
  std::thread readiness_;
  std::atomic<bool> ready_{false};
  std::string dashboard_route_;  // Current listener advertisement, guarded by stop_mutex_.
  std::mutex stop_mutex_;
  std::condition_variable stop_cv_;
  bool stopping_ = false;
  struct alignas(64) WorkerCounters {
    std::array<std::atomic<uint64_t>, 7> calls{};   // Decisions issued by this worker, indexed by RootWire operation.
    std::array<std::atomic<uint64_t>, 7> errors{};  // Failed decisions by the same operation.
  };
  std::unique_ptr<WorkerCounters[]> counters_;
  protocol::ControlListener listener_;
};
}  // namespace kyte::v2
