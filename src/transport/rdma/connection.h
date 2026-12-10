#pragma once
#include <infiniband/verbs.h>
#include <rdma/rdma_cma.h>

#include <array>
#include <memory>

#include "common/io_deadline.h"
#include "transport/rdma/socket.h"

namespace kytestore::wire::rdma {
using Deadline = kyte::v2::local::IoDeadline;
using EndPoint = photon::net::EndPoint;
struct ChannelDeleter {
  void operator()(rdma_event_channel* channel) const {
    int saved = errno;
    rdma_destroy_event_channel(channel);
    errno = saved;
  }
};
struct IdDeleter {
  void operator()(rdma_cm_id* id) const {
    int saved = errno;
    rdma_destroy_id(id);
    errno = saved;
  }
};
using Channel = std::unique_ptr<rdma_event_channel, ChannelDeleter>;
using Id = std::unique_ptr<rdma_cm_id, IdDeleter>;
Channel NewChannel();
int Address(sockaddr* address, EndPoint& endpoint);
int Error(int code);

// The lane's RTC is the sole CQ consumer. Destruction removes the QP before releasing any DMA-visible storage.
class Connection final : public photon::net::ISocketStream {
 public:
  Connection(Channel channel, Id id) : channel_(std::move(channel)), id_(std::move(id)) {}
  ~Connection() override;
  bool Open();
  void SetPeer(const Peer& peer);
  void PendingAccept() { accept_end_ = Deadline(2'000'000).ExpiresUs(); }
  rdma_cm_id* id() const { return id_.get(); }
  bool Lost();
  Counters counters() const { return counters_; }

  ssize_t send(const iovec* parts, int count, int flags) override;
  ssize_t recv(const iovec* parts, int count, int flags) override;
  ssize_t send(const void* p, size_t n, int f) override {
    iovec part{const_cast<void*>(p), n};
    return send(&part, 1, f);
  }
  ssize_t recv(void* p, size_t n, int f) override {
    iovec part{p, n};
    return recv(&part, 1, f);
  }
  ssize_t read(void* p, size_t n) override { return recv(p, n, 0); }
  ssize_t write(const void* p, size_t n) override { return send(p, n, 0); }
  ssize_t readv(const iovec* v, int n) override { return recv(v, n, 0); }
  ssize_t writev(const iovec* v, int n) override { return send(v, n, 0); }
  ssize_t sendfile(int, off_t, size_t) override { return Error(EOPNOTSUPP); }
  int shutdown(ShutdownHow) override;
  int close() override { return shutdown(ShutdownHow::ReadWrite); }
  Object* get_underlay_object(uint64_t) override { return nullptr; }
  int getsockname(EndPoint& ep) override { return Address(rdma_get_local_addr(id()), ep); }
  int getpeername(EndPoint& ep) override { return Address(rdma_get_peer_addr(id()), ep); }
  int getsockname(char*, size_t) override { return Error(EAFNOSUPPORT); }
  int getpeername(char*, size_t) override { return Error(EAFNOSUPPORT); }
  int setsockopt(int, int, const void*, socklen_t) override { return Error(ENOPROTOOPT); }
  int getsockopt(int level, int key, void* value, socklen_t* size) override;
  uint64_t timeout() const override { return timeout_; }
  void timeout(uint64_t us) override { timeout_ = us; }

 private:
  bool Fail(int error);
  bool FinishAccept(const Deadline&);
  bool PostReceive(unsigned slot);
  bool Post(unsigned slot, size_t bytes);
  bool ReturnCredits(bool force);
  bool OnCompletion(const ibv_wc&);
  int Poll();
  bool Progress(const Deadline&);
  char* Slot(unsigned index) const { return slab_.get() + index * kStride; }
  struct Received {
    unsigned slot;    // Registered RQ slot held by the stream parser.
    uint32_t offset;  // First unread byte, including the transport prefix.
    uint32_t end;     // Exclusive end from the CQE.
  };
  Channel channel_;  // Private CM channel, released after its ID.
  Id id_;            // Connected or connecting CM identifier.
  ibv_comp_channel* events_ = nullptr;
  ibv_cq* cq_ = nullptr;
  ibv_pd* pd_ = nullptr;
  ibv_mr* mr_ = nullptr;
  int poll_fd_ = -1;  // Pollable set containing both CM and CQ event descriptors.
  std::unique_ptr<char, decltype(&std::free)> slab_{nullptr, &std::free};
  std::array<Received, kReceives> incoming_{};  // Received data remains pinned until fully consumed.
  unsigned front_ = 0, count_ = 0;
  unsigned free_tx_ = (1U << kSends) - 1;  // A bit becomes free only on its SEND CQE.
  Peer peer_;
  unsigned remote_ = 0;         // Peer slots still available, including one reserved for credit messages.
  unsigned returned_ = 0;       // Local reposts not yet advertised to the peer.
  int failure_ = 0;             // Terminal provider/protocol error, sticky until the connection is destroyed.
  bool receive_ended_ = false;  // The CQ can no longer extend the contiguous prefix in incoming_.
  uint64_t timeout_ = UINT64_MAX;
  uint64_t accept_end_ = 0;  // Absolute handshake deadline for an accepted QP awaiting its first RPC.
  bool cq_armed_ = false;    // A one-shot completion notification is outstanding. Only the owning RTC consumes it.
  Counters counters_;
};
}  // namespace kytestore::wire::rdma
