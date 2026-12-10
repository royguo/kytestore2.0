#pragma once

#include <photon/net/socket.h>
#include <poll.h>

#include <functional>

#include "kytestore/chunk_options.h"
#include "transport/rdma/protocol.h"
#ifdef KYTE_ENABLE_RDMA
#include "transport/rdma/socket.h"
#endif

namespace kytestore::wire {
class ChunkWireTrace;
struct ChunkStream {
  using Socket = photon::net::ISocketStream;
  ChunkStream(Socket* s, ChunkTransport kind = ChunkTransport::Tcp) : stream(s), transport(kind) {}
  operator Socket*() const { return stream; }
  Socket* operator->() const { return stream; }
  Socket* stream;                  // Borrowed socket owned by the client lane or server connection pool.
  ChunkTransport transport;        // Actual transport selected when the stream connected.
  ChunkWireTrace* wire = nullptr;  // Borrowed only for the duration of a detailed physical data RPC.
};

// Both factories produce Photon byte streams on the current RTC owner. Only the TCP
// implementation exposes a kernel socket to poll, sendmsg and the NOFILE guard.
struct ChunkSocket {
  static constexpr size_t kRdmaBufferBytes = rdma::kRegisteredBytes;
  static const char* Name(ChunkTransport kind) { return kind == ChunkTransport::Tcp ? "TCP" : "RDMA"; }
  static photon::net::ISocketClient* Client(ChunkTransport kind) {
    if (kind == ChunkTransport::Tcp) return photon::net::new_tcp_socket_client();
#ifdef KYTE_ENABLE_RDMA
    return rdma::NewClient();
#else
    errno = EOPNOTSUPP;
    return nullptr;
#endif
  }
  static photon::net::ISocketServer* Server(ChunkTransport kind, std::function<bool()> has_room = {}) {
    if (kind == ChunkTransport::Tcp) return photon::net::new_tcp_socket_server();
#ifdef KYTE_ENABLE_RDMA
    return rdma::NewServer(std::move(has_room));
#else
    errno = EOPNOTSUPP;
    return nullptr;
#endif
  }
  static bool IdleDisconnected(ChunkTransport kind, photon::net::ISocketStream* stream) {
    pollfd peer{stream->get_underlay_fd(), POLLIN, 0};
#ifdef KYTE_ENABLE_RDMA
    if (kind == ChunkTransport::Rdma) return rdma::Disconnected(stream);
#endif
    return kind == ChunkTransport::Tcp && ::poll(&peer, 1, 0) > 0;
  }
};
}  // namespace kytestore::wire
