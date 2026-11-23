#pragma once
#include "kyte/config.h"
#include "kyte/lifecycle.h"
namespace kyte::v2 {
// Phase 1 module skeleton; Start does not launch a service.
class RootServer {
 public:
  RootServer() = default;
  ~RootServer();
  RootServer(const RootServer&) = delete;
  RootServer& operator=(const RootServer&) = delete;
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
