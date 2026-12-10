#pragma once

#include <photon/net/socket.h>
#include <photon/thread/thread.h>

#include <functional>
#include <list>
#include <memory>

#include "service/metrics_types.h"
#include "transport/chunk_socket.h"

namespace kyte::v2::local {
// All operations run on the CS storage owner. One handler serves a bound socket until it disconnects.
class RpcConnectionPool {
 public:
  using Stream = photon::net::ISocketStream;
  struct Connection {
    Stream* stream;                       // Borrowed for this handler, owned by the pool.
    kytestore::ChunkTransport transport;  // Fixed when accepted. Only TCP exposes a kernel socket.
    operator Stream*() const { return stream; }
  };
  RpcConnectionPool(RpcConnectionResources resources, std::function<void(Connection)> serve);
  bool Accept(std::unique_ptr<Stream> stream, kytestore::ChunkTransport transport = kytestore::ChunkTransport::Tcp);
  bool RecordAcceptError(int error);
  void Start() { stopping_ = false; }
  void Close();
  bool Empty() const { return active_.empty() && idle_.empty(); }
  RpcConnectionStats Stats() const;

 private:
  struct Handler {
    std::unique_ptr<Stream> stream;  // Current peer, destroyed when its serving loop exits.
    kytestore::ChunkTransport transport = kytestore::ChunkTransport::Tcp;  // Transport of the active stream.
    photon::condition_variable ready;  // Owner-local wakeup on reuse, pressure or shutdown.
  };
  using Handlers = std::list<Handler>;
  void Run(Handlers::iterator handler);
  void WakeIdle();

  const RpcConnectionResources resources_;
  std::function<void(Connection)> serve_;
  size_t rdma_connections_ = 0;  // Active streams charged against the registered buffer budget.
  Handlers active_, idle_;
  RpcConnectionStats stats_;
  bool stopping_ = false;
};
}  // namespace kyte::v2::local
