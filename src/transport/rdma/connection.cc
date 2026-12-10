#include "transport/rdma/connection.h"

#include <fcntl.h>
#include <photon/io/fd-events.h>
#include <sys/epoll.h>
#include <unistd.h>

#include <algorithm>
#include <bit>

#include "common/log.h"

namespace kytestore::wire::rdma {
int Error(int code) {
  errno = code;
  return -1;
}
bool Connection::Fail(int error) {
  if (!failure_) failure_ = error ? error : EIO;
  Error(failure_);
  return false;
}
void Connection::StopDma() {
  const int saved = errno;
  // No WQE can still reach the slab after QP destruction, including on a timeout with unobserved CQEs.
  if (id_->qp) {
    if (peer_.slots) rdma_disconnect(id());
    rdma_destroy_qp(id());
  }
  errno = saved;
}
Connection::~Connection() {
  const int saved = errno;
  StopDma();
  if (exposure_) exposure_->Release();
  for (auto& ref : mappings_)
    if (auto mapping = ref.lock()) mapping->Reset();
  if (mr_) ibv_dereg_mr(mr_);
  if (slab_charge_) budget_->Give(slab_charge_);
  if (cq_) ibv_destroy_cq(cq_);
  if (events_) ibv_destroy_comp_channel(events_);
  if (pd_) ibv_dealloc_pd(pd_);
  if (poll_fd_ >= 0) ::close(poll_fd_);
  errno = saved;
}
bool Connection::Open(unsigned peer_modes, unsigned peer_read_depth, QueuePairOptions options,
                      kytestore_rdma_params_t sdk) {
  qp_options_ = options;
  sdk_params_ = sdk;
  if (budget_) {
    if (!budget_->Take(kRegisteredBytes)) return Fail(ENOBUFS);
    slab_charge_ = kRegisteredBytes;
  }
  if (!budget_) {
    const char* minimum = std::getenv("KYTE_RDMA_DIRECT_MIN_BYTES");
    uint64_t value;
    if (minimum && SystemUtil::ParseUnsigned(minimum, value)) threshold_ = value;
  }
  pd_ = ibv_alloc_pd(id_->verbs);
  if (!pd_) return false;
  events_ = ibv_create_comp_channel(id_->verbs);
  if (!events_ || fcntl(events_->fd, F_SETFL, O_NONBLOCK) < 0) return false;
  if (!CreateQueues(peer_modes, peer_read_depth)) return false;
  void* slab = nullptr;
  const int error = posix_memalign(&slab, 4096, kRegisteredBytes);
  if (error) return Fail(error);
  slab_.reset(static_cast<char*>(slab));
  mr_ = ibv_reg_mr(pd_, slab, kRegisteredBytes, int(IBV_ACCESS_LOCAL_WRITE));
  if (!mr_) return false;
  poll_fd_ = epoll_create1(EPOLL_CLOEXEC);
  if (poll_fd_ < 0) return false;
  for (auto fd : {events_->fd, channel_->fd}) {
    epoll_event event{};
    event.events = EPOLLIN;
    event.data.fd = fd;
    if (epoll_ctl(poll_fd_, EPOLL_CTL_ADD, fd, &event)) return false;
  }
  for (unsigned i = 0; i < kReceives; ++i)
    if (!PostReceive(i)) return false;
  return true;
}
void Connection::SetPeer(const Peer& peer) {
  modes_ &= peer.modes;
  if (!budget_ && !peer.tuning && (sdk_params_.max_sge || sdk_params_.direct_depth)) modes_ = 0;
  peer_ = peer;
  remote_ = peer.slots;
}
bool Connection::PostReceive(unsigned slot) {
  ibv_sge sge{reinterpret_cast<uintptr_t>(Slot(slot)), kStride, mr_->lkey};
  ibv_recv_wr wr{}, *bad = nullptr;
  wr.wr_id = slot;
  wr.sg_list = &sge;
  wr.num_sge = 1;
  const int rc = ibv_post_recv(id_->qp, &wr, &bad);
  return !rc || Fail(rc);
}
bool Connection::Post(unsigned slot, size_t bytes) {
  const auto credits = htonl(returned_);
  std::memcpy(Slot(kReceives + slot), &credits, kCreditBytes);
  ibv_sge sge{reinterpret_cast<uintptr_t>(Slot(kReceives + slot)), uint32_t(bytes + kCreditBytes), mr_->lkey};
  ibv_send_wr wr{}, *bad = nullptr;
  wr.wr_id = kReceives + slot;
  wr.sg_list = &sge;
  wr.num_sge = 1;
  wr.opcode = IBV_WR_SEND;
  wr.send_flags = IBV_SEND_SIGNALED;
  const int rc = ibv_post_send(id_->qp, &wr, &bad);
  if (rc) return Fail(rc);
  free_tx_ &= ~(1U << slot);
  returned_ = 0;
  --remote_;
  if (bytes)
    ++counters_.data_tx;
  else
    ++counters_.credit_tx;
  return true;
}
bool Connection::ReturnCredits(bool force) {
  // Coalesce reposts into the next data SEND. When the other end is streaming, free it before it exhausts its RQ.
  if (!returned_ || (!force && returned_ < kReceives / 2) || !remote_ || !free_tx_) return true;
  return Post(std::countr_zero(free_tx_), 0);
}
bool Connection::OnCompletion(const ibv_wc& wc) {
  if (wc.status != IBV_WC_SUCCESS) {
    if (wc.status != IBV_WC_WR_FLUSH_ERR)
      LOG(WARNING, "rdma_completion_failed qp=%u wr=%llu status=%u vendor=%u", wc.qp_num,
          static_cast<unsigned long long>(wc.wr_id), unsigned(wc.status), wc.vendor_err);
    Fail(wc.status == IBV_WC_RETRY_EXC_ERR ? ETIMEDOUT : ECONNRESET);
    // SQ and RQ share a CQ. A failed SEND can precede valid RECVs. Only wr_id identifies the queue on error.
    return wc.wr_id >= kReceives && wc.wr_id < kReceives + kSends + qp_.Slots();
  }
  if ((wc.opcode == IBV_WC_RDMA_READ || wc.opcode == IBV_WC_RDMA_WRITE) && wc.wr_id >= kReceives + kSends &&
      wc.wr_id < kReceives + kSends + qp_.Slots()) {
    const unsigned slot = wc.wr_id - kReceives - kSends;
    if (!(direct_slots_ & (uint64_t{1} << slot))) return Fail(EPROTO);
    direct_slots_ &= ~(uint64_t{1} << slot);
    --outstanding_;
    counters_.direct_bytes += posted_bytes_[slot];
    return true;
  }
  if (wc.opcode == IBV_WC_SEND && wc.wr_id >= kReceives && wc.wr_id < kReceives + kSends) {
    const unsigned bit = 1U << (wc.wr_id - kReceives);
    if (free_tx_ & bit) return Fail(EPROTO);
    free_tx_ |= bit;
    ++counters_.send_cqe;
    return true;
  }
  if (wc.opcode != IBV_WC_RECV || wc.wr_id >= kReceives || wc.byte_len < kCreditBytes || wc.byte_len > kStride)
    return Fail(EPROTO);
  unsigned slot = wc.wr_id;
  uint32_t grant;
  std::memcpy(&grant, Slot(slot), kCreditBytes);
  grant = ntohl(grant);
  if (grant > peer_.slots - remote_) return Fail(EPROTO);
  remote_ += grant;
  if (wc.byte_len == kCreditBytes) {
    if (!grant) return Fail(EPROTO);
    if (!failure_ && PostReceive(slot)) ++returned_;
    ++counters_.credit_rx;
    return true;
  }
  if (count_ == kReceives) return Fail(EPROTO);
  incoming_[(front_ + count_++) % kReceives] = {slot, kCreditBytes, wc.byte_len};
  ++counters_.data_rx;
  return true;
}
int Connection::Poll() {
  if (receive_ended_) return Error(failure_);
  ibv_wc completions[kReceives + kSends];
  for (;;) {
    const int count = ibv_poll_cq(cq_, kReceives + kSends, completions);
    if (count < 0) {
      Fail(EIO);
      break;
    }
    for (int i = 0; i < count; ++i) {
      if (!OnCompletion(completions[i])) {
        receive_ended_ = true;
        return -1;
      }
    }
    if (!failure_) return count;
    // After a send or repost failure, drain only already-ready completions. No new work is posted.
    if (!count) break;
  }
  receive_ended_ = true;
  return Error(failure_);
}
bool Connection::Lost() {
  if (failure_) return true;
  rdma_cm_event* event = nullptr;
  if (!rdma_get_cm_event(channel_.get(), &event)) {
    rdma_ack_cm_event(event);
    Fail(ECONNRESET);
  } else if (errno != EAGAIN && errno != EWOULDBLOCK) {
    Fail(errno);
  }
  return failure_ != 0;
}
bool Connection::Progress(const Deadline& deadline) {
  for (;;) {
    if (deadline.Expired()) return Fail(ETIMEDOUT);
    const int n = Poll();
    if (n) return n > 0;
    if (!ReturnCredits(false)) return false;
    if (!cq_armed_) {
      // An active QP can drain its CQ without generating an interrupt per SEND. Arm only on the sleep path and
      // poll again to close the race between the first empty observation and requesting a notification.
      const int rc = ibv_req_notify_cq(cq_, 0);
      if (rc) return Fail(rc);
      cq_armed_ = true;
      const int available = Poll();
      if (available) return available > 0;
    }
    ++counters_.sleeps;
    if (photon::wait_for_fd_readable(poll_fd_, deadline.Remaining())) return Fail(errno);
    epoll_event events[2];
    const int ready = epoll_wait(poll_fd_, events, 2, 0);
    if (ready < 0 && errno != EINTR) return Fail(errno);
    for (int i = 0; i < ready; ++i) {
      if (events[i].data.fd == events_->fd) {
        ibv_cq* cq;
        void* context;
        if (ibv_get_cq_event(events_, &cq, &context)) {
          if (errno == EAGAIN) continue;
          return Fail(errno);
        }
        ibv_ack_cq_events(cq, 1);
        if (cq != cq_) return Fail(EPROTO);
        cq_armed_ = false;
      } else {
        // Deliver any completed response bytes before reporting a disconnect from the private CM channel.
        const int available = Poll();
        if (available) return available > 0;
        if (Lost()) return false;
      }
    }
  }
}
ssize_t Connection::send(const iovec* parts, int count, int flags) {
  if (flags || count < 0) return Error(EINVAL);
  if (!count) return 0;
  if (failure_) return Error(failure_);
  Deadline deadline(timeout_);
  if (accept_end_ && !FinishAccept(deadline)) return -1;
  if (remote_ <= 1) ++counters_.credit_wait;
  while (remote_ <= 1 || !free_tx_) {
    if (!ReturnCredits(remote_ <= 1) || !Progress(deadline)) return -1;
  }
  const unsigned slot = std::countr_zero(free_tx_);
  char* out = Slot(kReceives + slot) + kCreditBytes;
  size_t bytes = 0;
  for (int i = 0; i < count && bytes < peer_.payload; ++i) {
    size_t n = std::min<size_t>(parts[i].iov_len, peer_.payload - bytes);
    if (n) std::memcpy(out + bytes, parts[i].iov_base, n);
    bytes += n;
  }
  counters_.staged_tx += bytes;
  // The caller can release its iovecs as soon as the registered copy is posted. The slot stays owned by the SQ.
  return !bytes || Post(slot, bytes) ? ssize_t(bytes) : -1;
}
ssize_t Connection::recv(const iovec* parts, int count, int flags) {
  if (flags || count < 0) return Error(EINVAL);
  if (!count || std::none_of(parts, parts + count, [](const iovec& p) { return p.iov_len; })) return 0;
  Deadline deadline(timeout_);
  if (accept_end_) {
    if (failure_) return Error(failure_);
    if (!FinishAccept(deadline)) return -1;
  }
  while (!count_ && !failure_) Progress(deadline);
  // A RECV can complete before disconnect flushes the other posted slots. The RPC parser may need several
  // recv calls for its header and body. Deliver the contiguous prefix before surfacing the terminal error.
  if (!count_ && !receive_ended_ && failure_ != ETIMEDOUT) Poll();
  if (!count_) return Error(failure_);
  size_t bytes = 0;
  for (int i = 0; i < count && count_; ++i) {
    char* out = static_cast<char*>(parts[i].iov_base);
    size_t remaining = parts[i].iov_len;
    while (remaining && count_) {
      auto& head = incoming_[front_];
      size_t n = std::min<size_t>(head.end - head.offset, remaining);
      std::memcpy(out, Slot(head.slot) + head.offset, n);
      out += n;
      bytes += n;
      remaining -= n;
      head.offset += n;
      if (head.offset != head.end) continue;
      if (!failure_ && PostReceive(head.slot)) ++returned_;
      front_ = (front_ + 1) % kReceives;
      --count_;
    }
  }
  if (!failure_) ReturnCredits(false);
  counters_.staged_rx += bytes;
  return ssize_t(bytes);
}
int Connection::shutdown(ShutdownHow) {
  if (!failure_ && id_->qp) rdma_disconnect(id());
  receive_ended_ = true;
  count_ = 0;
  Fail(ECONNRESET);
  return 0;
}
int Connection::getsockopt(int level, int key, void* value, socklen_t* size) {
  if (level != SOL_SOCKET || (key != SO_SNDBUF && key != SO_RCVBUF) || !size || *size < sizeof(int))
    return Error(ENOPROTOOPT);
  const int bytes = (key == SO_SNDBUF ? kSends : kReceives) * kStride;
  std::memcpy(value, &bytes, sizeof(bytes));
  *size = sizeof(bytes);
  return 0;
}
bool Disconnected(photon::net::ISocketStream* s) { return static_cast<Connection*>(s)->Lost(); }
Counters Observe(photon::net::ISocketStream* s) { return static_cast<Connection*>(s)->counters(); }
}  // namespace kytestore::wire::rdma
