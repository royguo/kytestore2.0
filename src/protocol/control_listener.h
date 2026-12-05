#pragma once

#include <cstdint>
#include <functional>
#include <thread>
#include <vector>

#include "common/status.h"

namespace kyte::protocol {
// A bounded pool owns accepted sockets until the handler's per-request deadline.
class ControlListener {
 public:
  ~ControlListener() { Stop(); }
  v2::Status Start(const std::string& address, uint16_t port, unsigned workers, std::function<void(int)> handler);
  void Stop() noexcept;
  uint16_t port() const noexcept { return port_; }

 private:
  void Serve();
  int fd_ = -1;
  uint16_t port_ = 0;
  std::function<void(int)> handler_;
  std::vector<std::thread> workers_;
};
}  // namespace kyte::protocol
