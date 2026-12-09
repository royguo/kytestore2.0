#pragma once

#include <photon/net/socket.h>
#include <photon/thread/thread.h>

#include <functional>
#include <list>
#include <memory>

#include "service/metrics_types.h"

namespace kyte::v2::local {
// All operations run on the CS storage owner. One handler serves a bound socket until it disconnects.
class RpcConnectionPool {
 public:
  using Stream = photon::net::ISocketStream;
  RpcConnectionPool(RpcConnectionResources resources, std::function<void(Stream*)> serve);
  bool Accept(std::unique_ptr<Stream> stream);
  bool RecordAcceptError(int error);
  void Start() { stopping_ = false; }
  void Close();
  bool Empty() const { return active_.empty() && idle_.empty(); }
  RpcConnectionStats Stats() const;

 private:
  struct Handler {
    std::unique_ptr<Stream> stream;    // Current peer, destroyed when its serving loop exits.
    photon::condition_variable ready;  // Owner-local wakeup on reuse, pressure or shutdown.
  };
  using Handlers = std::list<Handler>;
  void Run(Handlers::iterator handler);
  void WakeIdle();

  const RpcConnectionResources resources_;
  std::function<void(Stream*)> serve_;
  Handlers active_, idle_;
  RpcConnectionStats stats_;
  bool stopping_ = false;
};
}  // namespace kyte::v2::local
