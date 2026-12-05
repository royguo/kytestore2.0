#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <thread>
#include <vector>

#include "common/status.h"

namespace kyte::protocol {
struct ListenerStats {
  uint64_t busy = 0;                // Workers currently serving an accepted connection.
  uint64_t workers = 0;             // Configured number of RPC worker threads.
  uint64_t accepted = 0;            // Connections admitted since this listener started.
  std::optional<uint64_t> pending;  // Established connections waiting for accept in the kernel.
  std::optional<uint64_t> backlog;  // Effective Linux listen backlog in connections.
};
// A bounded pool owns accepted sockets until the handler's per-request deadline.
class ControlListener {
 public:
  enum class Mode { Rpc, ObservedRpc, Management };
  using Handler = std::function<void(int, unsigned)>;  // Accepted socket and stable index of its owning worker.
  ~ControlListener() { Stop(); }
  v2::Status Start(const std::string& address, uint16_t port, unsigned workers, Handler handler, Mode mode = Mode::Rpc);
  ListenerStats Stats() const noexcept;
  void Stop() noexcept;
  uint16_t port() const noexcept { return port_; }

 private:
  struct alignas(64) Lane {
    std::atomic<uint64_t> sequence{0};  // Owner-published sequence, odd while the connection is busy.
  };
  std::unique_ptr<Lane[]> lanes_;
  void Serve(unsigned index, bool helper);
  int fd_ = -1;
  uint16_t port_ = 0;
  Handler handler_;
  std::vector<std::thread> workers_;
};
}  // namespace kyte::protocol
