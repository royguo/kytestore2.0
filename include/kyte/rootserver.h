#pragma once

#include "kyte/config.h"
#include "kyte/lifecycle.h"
#include "kyte/root/store.h"
#include <thread>
#include <vector>

namespace kyte::v2 {
struct RootServerOptions {
  ControlPlaneOptions metastore;
  std::string listen_address = "127.0.0.1";
  uint16_t port = 9700;
  unsigned workers = 4;
  static constexpr unsigned kMaxWorkers = 128;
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
  void Stop() noexcept;
  void Close() noexcept;
  ModuleState state() const noexcept { return lifecycle_.state(); }
  uint16_t port() const noexcept { return bound_port_; }
 private:
  void Serve();
  void Handle(int fd);
  void StopListener() noexcept;
  Lifecycle lifecycle_;
  RootServerOptions options_;
  std::unique_ptr<root::RootStore> store_;
  int listener_ = -1;
  uint16_t bound_port_ = 0;
  std::vector<std::thread> workers_;
};
}  // namespace kyte::v2
