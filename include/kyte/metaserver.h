#pragma once
#include "kyte/config.h"
#include "kyte/lifecycle.h"
namespace kyte::v2 {
// Phase 1 module skeleton; Start does not launch a service.
class MetaServer {
 public:
  MetaServer() = default;
  ~MetaServer();
  MetaServer(const MetaServer&) = delete;
  MetaServer& operator=(const MetaServer&) = delete;
  Status Initialize(const ControlPlaneOptions& options);
  Status Start();
  void Stop() noexcept;
  void Close() noexcept;
  ModuleState state() const noexcept;
 private:
  Lifecycle lifecycle_;
  ControlPlaneOptions options_;
};
}
