#pragma once
#include <infiniband/verbs.h>
#include <rdma/rdma_cma.h>

#include <array>
#include <memory>

#include "common/io_deadline.h"
#include "transport/rdma/direct.h"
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

struct LocalMapping;
// Owner-local memlock accounting shared by all accepted QPs on this listener.
class RegistrationBudget {
 public:
  explicit RegistrationBudget(size_t bytes) : available_(bytes) {}
  bool Fits(size_t bytes) const { return bytes <= available_ + reclaimable_; }
  bool Take(size_t bytes);
  void Park(LocalMapping& mapping);
  void Activate(LocalMapping& mapping);
  void Give(size_t bytes) { available_ += bytes; }

 private:
  size_t available_;
  size_t reclaimable_ = 0;        // Idle storage mappings that can be evicted to admit a new QP or active transfer.
  LocalMapping* idle_ = nullptr;  // Non-owning list. Mappings detach before either backing allocation or PD closes.
};
struct LocalMapping final : memory::DmaMapping {
  ibv_mr* mr = nullptr;                        // Locally accessible NIC registration for the CS storage allocation.
  std::shared_ptr<RegistrationBudget> budget;  // Owns the charge until deregistration.
  size_t charged = 0;                          // Bytes reserved against the listener including page alignment.
  LocalMapping* next = nullptr;                // Next reclaimable mapping in this listener's budget.
  LocalMapping** link = nullptr;               // Pointer that refers to this idle mapping, null while active.
  void Reset();
  ~LocalMapping() override { Reset(); }
};
// The lane's RTC is the sole CQ consumer. Destruction removes the QP before releasing any DMA-visible storage.
class Connection final : public photon::net::ISocketStream {
 public:
  Connection(Channel channel, Id id, std::shared_ptr<RegistrationBudget> budget = {})
      : channel_(std::move(channel)), id_(std::move(id)), budget_(std::move(budget)) {}
  ~Connection() override;
  bool Open(unsigned peer_modes = 0, unsigned peer_read_depth = 0, QueuePairOptions options = {},
            kytestore_rdma_params_t sdk = {});
  bool ReportsPlan() const { return peer_.tuning; }
  uint64_t BindPlan() const { return peer_.tuning ? PackPlan(qp_) : UINT64_MAX; }
  unsigned read_depth() const { return budget_ ? qp_.read_depth : responder_depth_; }
  unsigned modes() const { return modes_; }
  bool direct(bool append) const { return modes_ & (append ? kPull : kPush); }
  bool Eligible(size_t bytes, bool append) const { return direct(append) && threshold_ && bytes >= threshold_; }
  Placement Transfer(RemoteCursor& remote, iovec backing, memory::DmaMappingSlot* slot, std::span<const iovec> pages,
                     bool pull, const Deadline& deadline);
  void Fallback() { ++counters_.inline_fallback; }
  void SetPeer(const Peer& peer);
  void PendingAccept() { accept_end_ = Deadline(2'000'000).ExpiresUs(); }
  rdma_cm_id* id() const { return id_.get(); }
  bool Lost();
  Counters counters() const {
    auto out = counters_;
    out.read_sge = qp_.read_sge;
    out.write_sge = qp_.write_sge;
    out.read_depth = qp_.read_depth;
    out.write_depth = qp_.write_depth;
    return out;
  }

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
  friend class Exposure;
  kytestore_rdma_params_t sdk_params_{};  // This SDK's proposal, used only for its own QP.
  bool CreateQueues(unsigned peer_modes, unsigned peer_read_depth);
  void StopDma();
  std::shared_ptr<LocalMapping> Map(iovec backing, memory::DmaMappingSlot* slot);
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
  std::shared_ptr<RegistrationBudget> budget_;           // Server-side shared registered-memory budget.
  size_t slab_charge_ = 0;                               // Pinned bytes reserved for this connection's stream buffers.
  Exposure* exposure_ = nullptr;                         // SDK keys belonging to the single outstanding RPC.
  std::array<std::weak_ptr<LocalMapping>, 8> mappings_;  // Bounded, allocation-owned CS pool mappings.
  size_t next_mapping_ = 0;                              // Next cache entry to retire on this lane.
  size_t threshold_ = kDirectThreshold;  // SDK minimum payload bytes for direct placement, zero disables offers.
  unsigned modes_ = 0;            // One-sided directions supported locally and, after the CM handshake, by the peer.
  QueuePairOptions qp_options_;   // CS policy used to size this connection, including its storage batch.
  QueuePairLimits device_;        // Local device and remote CM ceilings before policy or provider adjustments.
  QueuePairPlan qp_;              // Effective CS limits, narrowed after QP creation and CM establishment.
  unsigned responder_depth_ = 0;  // Local READ responder resources advertised by the SDK.
  unsigned outstanding_ = 0;      // Signaled one-sided WRs posted by this serialized connection.
  uint64_t direct_slots_ = 0;     // Bit per occupied direct SQ slot, separate from control SENDs.
  std::array<uint32_t, kPlacementPages> posted_bytes_{};  // Logical length of each outstanding one-sided WR.
  static_assert(kPlacementPages <= sizeof(direct_slots_) * 8);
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
