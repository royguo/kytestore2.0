#pragma once

#include <photon/net/socket.h>
#include <poll.h>

#include "kytestore/chunk_options.h"

#ifdef KYTE_ENABLE_RDMA
#include <photon/net/rsocket/rsocket.h>
#include <rdma/rsocket.h>
#endif

namespace kytestore::wire {
// Both factories produce Photon byte streams on the current RTC owner. Only the TCP
// implementation exposes a kernel socket to poll, sendmsg and the NOFILE guard.
struct ChunkSocket {
  // Total send and receive ring bytes requested per RDMA connection.
  static constexpr size_t kRdmaBufferBytes = 64U << 10;
  template <typename Socket>
  static Socket* ConfigureRdma(Socket* socket) {
    const int bytes = kRdmaBufferBytes / 2;
    if (socket && (socket->setsockopt(SOL_SOCKET, SO_SNDBUF, &bytes, sizeof(bytes)) < 0 ||
                   socket->setsockopt(SOL_SOCKET, SO_RCVBUF, &bytes, sizeof(bytes)) < 0)) {
      const auto error = errno;
      delete socket;
      errno = error;
      return nullptr;
    }
    return socket;
  }
  static const char* Name(ChunkTransport kind) { return kind == ChunkTransport::Tcp ? "TCP" : "RDMA"; }
  static photon::net::ISocketClient* Client(ChunkTransport kind) {
    if (kind == ChunkTransport::Tcp) return photon::net::new_tcp_socket_client();
#ifdef KYTE_ENABLE_RDMA
    return ConfigureRdma(photon::net::new_rsocket_client());
#else
    errno = EOPNOTSUPP;
    return nullptr;
#endif
  }
  static photon::net::ISocketServer* Server(ChunkTransport kind) {
    if (kind == ChunkTransport::Tcp) return photon::net::new_tcp_socket_server();
#ifdef KYTE_ENABLE_RDMA
    return ConfigureRdma(photon::net::new_rsocket_server());
#else
    errno = EOPNOTSUPP;
    return nullptr;
#endif
  }
  static bool IdleDisconnected(ChunkTransport kind, photon::net::ISocketStream* stream) {
    pollfd peer{stream->get_underlay_fd(), POLLIN, 0};
#ifdef KYTE_ENABLE_RDMA
    if (kind == ChunkTransport::Rdma) return ::rpoll(&peer, 1, 0) > 0;
#endif
    return kind == ChunkTransport::Tcp && ::poll(&peer, 1, 0) > 0;
  }
};
}  // namespace kytestore::wire
