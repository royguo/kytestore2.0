#include <fcntl.h>
#include <photon/io/fd-events.h>

#include <climits>

#include "common/log.h"
#include "transport/rdma/connection.h"

namespace kytestore::wire::rdma {
Channel NewChannel() {
  Channel channel(rdma_create_event_channel());
  if (!channel || fcntl(channel->fd, F_SETFL, O_NONBLOCK) < 0) return {};
  return channel;
}
int Address(sockaddr* address, EndPoint& endpoint) {
  if (address->sa_family == AF_INET) {
    const auto* ipv4 = reinterpret_cast<const sockaddr_in*>(address);
    endpoint = {photon::net::IPAddr(ipv4->sin_addr), ntohs(ipv4->sin_port)};
    return 0;
  }
  if (address->sa_family == AF_INET6) {
    const auto* ipv6 = reinterpret_cast<const sockaddr_in6*>(address);
    endpoint = {photon::net::IPAddr(ipv6->sin6_addr), ntohs(ipv6->sin6_port)};
    return 0;
  }
  return Error(EAFNOSUPPORT);
}
static sockaddr_storage Encode(const EndPoint& ep) {
  sockaddr_storage store{};
  if (ep.is_ipv4()) {
    auto& addr = reinterpret_cast<sockaddr_in&>(store);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = ep.addr.to_nl();
    addr.sin_port = htons(ep.port);
  } else {
    auto& addr = reinterpret_cast<sockaddr_in6&>(store);
    addr.sin6_family = AF_INET6;
    addr.sin6_addr = ep.addr.addr;
    addr.sin6_port = htons(ep.port);
  }
  return store;
}
static Id NewId(const Channel& ch) {
  rdma_cm_id* id = nullptr;
  if (!ch || rdma_create_id(ch.get(), &id, nullptr, RDMA_PS_TCP)) return {};
  return Id(id);
}
static rdma_cm_event* Event(rdma_event_channel* channel, const Deadline& deadline) {
  for (;;) {
    rdma_cm_event* event = nullptr;
    if (!rdma_get_cm_event(channel, &event)) return event;
    if (errno != EAGAIN && errno != EWOULDBLOCK) return nullptr;
    const auto left = deadline.Remaining();
    if (!left) {
      Error(ETIMEDOUT);
      return nullptr;
    }
    if (photon::wait_for_fd_readable(channel->fd, left)) return nullptr;
  }
}
static bool Expect(rdma_cm_id* id, rdma_cm_event_type type, const Deadline& deadline, Peer* peer = nullptr) {
  auto* event = Event(id->channel, deadline);
  if (!event) return false;
  int error = 0;
  if (event->event != type || event->id != id || event->status)
    error = event->event == RDMA_CM_EVENT_REJECTED        ? ECONNREFUSED
            : event->status < 0 && event->status >= -4095 ? -event->status
                                                          : ECONNRESET;
  else if (peer && !peer->Decode({static_cast<const unsigned char*>(event->param.conn.private_data),
                                  event->param.conn.private_data_len}))
    error = EPROTO;
  rdma_ack_cm_event(event);
  if (!error) return true;
  Error(error);
  return false;
}
bool Connection::FinishAccept(const Deadline& deadline) {
  const auto end = Deadline::Until(std::min(accept_end_, deadline.ExpiresUs()));
  if (!Expect(id(), RDMA_CM_EVENT_ESTABLISHED, end)) return Fail(errno);
  accept_end_ = 0;
  return true;
}
static rdma_conn_param Params(const Hello& hello) {
  rdma_conn_param params{};
  params.private_data = hello.data();
  params.private_data_len = sizeof(hello);
  params.retry_count = 7;
  params.rnr_retry_count = 7;
  return params;
}
static int TimeoutMillis(const Deadline& deadline) {
  return int(std::min<uint64_t>(INT_MAX, deadline.Remaining() / 1000 + 1));
}
class Client final : public photon::net::ISocketClient {
 public:
  Connection* connect(const EndPoint& remote, const EndPoint* local) override {
    const Deadline total(timeout_);
    // Reserve part of this transport's existing dial budget for an ephemeral port collision or transient CM timeout.
    // Both attempts precede BindTarget and every application byte. TCP fallback keeps its original deadline.
    const auto left = total.Remaining();
    const auto reserve = std::min<uint64_t>(left / 3, 250'000);
    const auto first = left == UINT64_MAX ? total : total.Capped(left - reserve);
    const char* stage = nullptr;
    auto* result = Dial(remote, local, first, stage);
    if (result) return result;
    int error = errno;
    if ((error == ETIMEDOUT || (error == EADDRINUSE && (!local || !local->port))) && total.Remaining()) {
      LOG(WARNING, "rdma_connect_retry phase=%s port=%u errno=%d", stage, unsigned(remote.port), error);
      result = Dial(remote, local, total, stage);
      if (result) return result;
      error = errno;
    }
    LOG(WARNING, "rdma_connect_failed phase=%s port=%u errno=%d", stage, unsigned(remote.port), error);
    Error(error);
    return nullptr;
  }
  Connection* connect(const char*, size_t) override {
    Error(EAFNOSUPPORT);
    return nullptr;
  }
  Object* get_underlay_object(uint64_t) override { return nullptr; }
  int setsockopt(int, int, const void*, socklen_t) override { return Error(ENOPROTOOPT); }
  int getsockopt(int, int, void*, socklen_t*) override { return Error(ENOPROTOOPT); }
  uint64_t timeout() const override { return timeout_; }
  void timeout(uint64_t us) override { timeout_ = us; }

 private:
  static Connection* Dial(const EndPoint& remote, const EndPoint* local, const Deadline& deadline, const char*& stage) {
    stage = "cm_id";
    auto channel = NewChannel();
    auto id = NewId(channel);
    if (!id) return nullptr;
    auto dest = Encode(remote);
    auto src = local ? Encode(*local) : sockaddr_storage{};
    stage = "address";
    if (rdma_resolve_addr(id.get(), local ? reinterpret_cast<sockaddr*>(&src) : nullptr,
                          reinterpret_cast<sockaddr*>(&dest), TimeoutMillis(deadline)) ||
        !Expect(id.get(), RDMA_CM_EVENT_ADDR_RESOLVED, deadline))
      return nullptr;
    stage = "route";
    if (rdma_resolve_route(id.get(), TimeoutMillis(deadline)) ||
        !Expect(id.get(), RDMA_CM_EVENT_ROUTE_RESOLVED, deadline))
      return nullptr;
    auto connection = std::make_unique<Connection>(std::move(channel), std::move(id));
    stage = "queue_pair";
    if (!connection->Open()) return nullptr;
    const auto hello = Handshake();
    auto params = Params(hello);
    Peer peer;
    stage = "connect";
    if (rdma_connect(connection->id(), &params)) return nullptr;
    stage = "established";
    if (!Expect(connection->id(), RDMA_CM_EVENT_ESTABLISHED, deadline, &peer)) return nullptr;
    connection->SetPeer(peer);
    return connection.release();
  }
  uint64_t timeout_ = UINT64_MAX;
};
class Server final : public photon::net::ISocketServer {
 public:
  explicit Server(std::function<bool()> has_room) : has_room_(std::move(has_room)) {}
  int bind(const EndPoint& ep) override {
    if (id_) return Error(EINVAL);
    channel_ = NewChannel();
    id_ = NewId(channel_);
    if (!id_) return -1;
    auto addr = Encode(ep);
    return rdma_bind_addr(id_.get(), reinterpret_cast<sockaddr*>(&addr));
  }
  int listen(int backlog) override { return rdma_listen(id_.get(), backlog); }
  Connection* accept(EndPoint* address) override {
    auto event = Event(channel_.get(), Deadline(timeout_));
    if (!event) return nullptr;
    if (event->event != RDMA_CM_EVENT_CONNECT_REQUEST) {
      rdma_ack_cm_event(event);
      Error(ECONNABORTED);
      return nullptr;
    }
    Id child(event->id);
    Peer peer;
    bool valid = peer.Decode(
        {static_cast<const unsigned char*>(event->param.conn.private_data), event->param.conn.private_data_len});
    rdma_ack_cm_event(event);
    // The owner admits this stream before accepting another. Check the pinned-byte budget before allocating the MR.
    if (has_room_ && !has_room_()) {
      rdma_reject(child.get(), nullptr, 0);
      Error(ENOBUFS);
      return nullptr;
    }
    auto channel = NewChannel();
    if (!valid || !channel || rdma_migrate_id(child.get(), channel.get())) {
      rdma_reject(child.get(), nullptr, 0);
      if (!valid) Error(EPROTO);
      return nullptr;
    }
    auto conn = std::make_unique<Connection>(std::move(channel), std::move(child));
    if (!conn->Open()) return nullptr;
    const auto hello = Handshake();
    auto params = Params(hello);
    conn->SetPeer(peer);
    if (rdma_accept(conn->id(), &params)) return nullptr;
    // The connection's own coroutine finishes the handshake. A stalled peer cannot hold up the listen backlog.
    conn->PendingAccept();
    if (address) conn->getpeername(*address);
    return conn.release();
  }
  int getsockname(EndPoint& ep) override { return Address(rdma_get_local_addr(id_.get()), ep); }
  int getpeername(EndPoint&) override { return Error(ENOTCONN); }
  int getsockname(char*, size_t) override { return Error(EAFNOSUPPORT); }
  int getpeername(char*, size_t) override { return Error(EAFNOSUPPORT); }
  int bind(const char*, size_t) override { return Error(EAFNOSUPPORT); }
  Object* get_underlay_object(uint64_t) override { return nullptr; }
  int setsockopt(int, int, const void*, socklen_t) override { return Error(ENOPROTOOPT); }
  int getsockopt(int, int, void*, socklen_t*) override { return Error(ENOPROTOOPT); }
  ISocketServer* set_handler(Handler) override {
    Error(EOPNOTSUPP);
    return nullptr;
  }
  int start_loop(bool) override { return Error(EOPNOTSUPP); }
  void terminate() override {}
  uint64_t timeout() const override { return timeout_; }
  void timeout(uint64_t us) override { timeout_ = us; }

 private:
  std::function<bool()> has_room_;
  Channel channel_;
  Id id_;
  uint64_t timeout_ = UINT64_MAX;
};
photon::net::ISocketClient* NewClient() { return new Client; }
photon::net::ISocketServer* NewServer(std::function<bool()> has_room) { return new Server(std::move(has_room)); }
}  // namespace kytestore::wire::rdma
