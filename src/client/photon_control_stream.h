#pragma once
#include <arpa/inet.h>
#include <photon/net/socket.h>
#include <photon/net/utils.h>

#include <memory>

#include "kyte/io_deadline.h"
#include "kyte/protocol/control_frame.h"
#include "kytestore/chunk_options.h"

namespace kyte::protocol {
class PhotonControlStream {
 public:
  using Deadline = v2::local::IoDeadline;
  explicit PhotonControlStream(Deadline deadline) : deadline_(deadline) {}
  bool Connect(const kytestore::ChunkServerEndpoint& target) {
    if (deadline_.Expired()) return false;
    in_addr ipv4{};
    photon::net::IPAddr ip;
    if (inet_pton(AF_INET, target.ip.c_str(), &ipv4) == 1)
      ip = photon::net::IPAddr(ipv4.s_addr);
    else {
      std::unique_ptr<photon::net::Resolver> dns(photon::net::new_default_resolver(0, deadline_.Remaining()));
      if (!dns || (ip = dns->resolve(target.ip)).undefined()) return false;
    }
    std::unique_ptr<photon::net::ISocketClient> dialer(photon::net::new_tcp_socket_client());
    if (!dialer || deadline_.Expired()) return false;
    dialer->timeout(deadline_.Remaining());
    conn_.reset(dialer->connect(photon::net::EndPoint(ip, target.port)));
    return conn_ && !deadline_.Expired();
  }
  template <class Buffer>
  bool Send(const Buffer& frame) {
    if (deadline_.Expired()) return false;
    conn_->timeout(deadline_.Remaining());
    return conn_->write(frame.data(), frame.size()) == ssize_t(frame.size());
  }
  template <class Buffer>
  bool Receive(Buffer& frame) {
    if (deadline_.Expired()) return false;
    conn_->timeout(deadline_.Remaining());
    return conn_->read(frame.data(), frame.size()) == ssize_t(frame.size());
  }

 private:
  Deadline deadline_;
  std::unique_ptr<photon::net::ISocketStream> conn_;
};
}  // namespace kyte::protocol
