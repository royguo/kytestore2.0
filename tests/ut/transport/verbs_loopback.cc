// In-process RC provider for the transport tests. Exercise the same CM, WQEs, CQ notifications and MR ownership
// as the native path. No provider symbols are linked into the product.
#include <infiniband/verbs.h>
#include <rdma/rdma_cma.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <array>
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <map>
#include <mutex>

#undef ibv_reg_mr
namespace kytestore::tests::verbs {
static std::mutex lock;
template <class T>
static T* New() {
  return new T{};
}
struct Event : rdma_cm_event {
  std::array<char, 255> data;  // Private data retained through acknowledgment.
};
struct Channel : rdma_event_channel {
  std::deque<Event*> events;  // CM events waiting on the semaphore fd.
};
struct Endpoint : rdma_cm_id {
  Endpoint* peer = nullptr;   // Protected by lock, cleared before peer destruction.
  int bound = -1;             // Real port reservation, also checks listener conflicts.
  bool passive = false;       // Accepted side of a connection, used to inject faults into replies.
  unsigned depth = 0;         // RDMA READ resources accepted by the responder.
  bool disconnected = false;  // A closed QP rejects new receive postings.
};
struct Queue : ibv_cq {
  std::deque<ibv_wc> ready;     // Completions in transport order.
  unsigned pending_direct = 0;  // Submitted one-sided WQEs whose completion has not yet been polled.
  bool armed = false;           // Consume at most one event per arm.
};
struct Signals : ibv_comp_channel {
  Queue* queue = nullptr;  // Single CQ attached to this completion channel.
};
struct Receive {
  uint64_t id;     // Posted wr_id echoed in the resulting CQE.
  ibv_sge memory;  // Registered capacity offered to the sender.
};
struct Pair : ibv_qp {
  unsigned send_sge = 1;                                  // QP-negotiated SGE count for data WQEs.
  unsigned direct_slots = 0;                              // SQ capacity reserved for one-sided transfers.
  Endpoint* endpoint;                                     // Parent CM connection.
  std::deque<std::pair<ibv_sge, unsigned char>> pending;  // DMA reads held until QP destruction in the timeout test.
  std::deque<Receive> slots;                              // Never deliver data without a posted receive.
};
static std::map<uint16_t, Endpoint*> listeners;
static std::map<uint32_t, ibv_mr*> regions;
static uint32_t next_key;
static std::map<uint32_t, Endpoint*> borrowed_remote;
static std::map<uint32_t, int> access_flags;
static unsigned Setting(const char* name, unsigned fallback) {
  const auto* value = std::getenv(name);
  return value ? unsigned(std::atoi(value)) : fallback;
}
static void Notify(int fd) {
  const uint64_t one = 1;
  assert(write(fd, &one, sizeof(one)) == sizeof(one));
}
static void Push(Endpoint* ep, rdma_cm_event_type type, const rdma_conn_param* params = nullptr) {
  auto* e = New<Event>();
  e->event = type;
  e->id = ep;
  if (params) {
    std::memcpy(e->data.data(), params->private_data, params->private_data_len);
    // Exercise negotiated segmentation against a peer with smaller registered slots.
    const char* limit = type == RDMA_CM_EVENT_CONNECT_REQUEST ? std::getenv("KYTE_TEST_VERBS_REPLY_SEGMENT") : nullptr;
    if (params->private_data_len >= 12 && (limit || std::getenv("KYTE_TEST_VERBS_8K"))) {
      uint32_t bytes = htonl(limit ? std::atoi(limit) : 8192);
      std::memcpy(e->data.data() + 4, &bytes, 4);
    }
    const char* bad_hello = std::getenv("KYTE_TEST_VERBS_BAD_HELLO");
    if (bad_hello && params->private_data_len &&
        std::strcmp(bad_hello, type == RDMA_CM_EVENT_CONNECT_REQUEST ? "request" : "reply") == 0)
      e->data[0] ^= 1;
    e->param.conn = *params;
    e->param.conn.initiator_depth = params->responder_resources;
    e->param.conn.responder_resources = params->initiator_depth;
    e->param.conn.private_data = e->data.data();
    e->param.conn.private_data_len = params->private_data_len;
    if (const char* words = std::getenv("KYTE_TEST_VERBS_HELLO_WORDS"))
      e->param.conn.private_data_len = std::min<unsigned>(params->private_data_len, 4 * std::atoi(words));
  }
  auto* ch = static_cast<Channel*>(ep->channel);
  ch->events.push_back(e);
  Notify(ch->fd);
}
static void Complete(ibv_cq* cq, uint64_t id, ibv_wc_opcode opcode, uint32_t bytes,
                     ibv_wc_status status = IBV_WC_SUCCESS) {
  auto* q = static_cast<Queue*>(cq);
  ibv_wc wc{};
  wc.wr_id = id;
  wc.status = status;
  wc.opcode = opcode;
  wc.byte_len = bytes;
  q->ready.push_back(wc);
  if (q->armed) {
    q->armed = false;
    Notify(q->channel->fd);
  }
}
static void Disconnect(Endpoint* ep) {
  if (!ep->peer) return;
  for (auto* end : {ep, ep->peer}) {
    end->disconnected = true;
    std::erase_if(borrowed_remote, [&](const auto& item) { return item.second == end; });
    if (auto* qp = static_cast<Pair*>(end->qp)) {
      for (const auto& slot : qp->slots) Complete(qp->recv_cq, slot.id, IBV_WC_RECV, 0, IBV_WC_WR_FLUSH_ERR);
      qp->slots.clear();
    }
    Push(end, RDMA_CM_EVENT_DISCONNECTED);
    end->peer = nullptr;
  }
}
static bool Valid(const ibv_sge& sge, ibv_pd* pd) {
  auto it = regions.find(sge.lkey);
  if (it == regions.end() || it->second->pd != pd) return false;
  const auto offset = sge.addr - reinterpret_cast<uintptr_t>(it->second->addr);
  return offset <= it->second->length && sge.length <= it->second->length - offset;
}
static int Send(ibv_qp* qp, ibv_send_wr* wr, ibv_send_wr** bad) {
  std::lock_guard guard(lock);
  auto* ep = static_cast<Pair*>(qp)->endpoint->peer;
  if (!ep || !ep->qp) {
    *bad = wr;
    return ECONNRESET;
  }
  auto* peer = static_cast<Pair*>(ep->qp);
  if (wr->opcode == IBV_WR_RDMA_READ || wr->opcode == IBV_WR_RDMA_WRITE) {
    auto* local = static_cast<Pair*>(qp);
    const bool pull = wr->opcode == IBV_WR_RDMA_READ;
    const unsigned cap = pull ? std::min(local->send_sge, Setting("KYTE_TEST_READ_SGE", 16)) : local->send_sge;
    assert(!wr->next && wr->num_sge > 0 && unsigned(wr->num_sge) <= cap && wr->send_flags == IBV_SEND_SIGNALED);
    const uint32_t key = wr->wr.rdma.rkey;
    uint64_t address = wr->wr.rdma.remote_addr;
    auto found = regions.find(key);
    assert(found != regions.end() && found->second->pd == peer->pd && found->second->rkey == key);
    assert(access_flags.at(key) & (pull ? IBV_ACCESS_REMOTE_READ : IBV_ACCESS_REMOTE_WRITE));
    if (std::getenv("KYTE_TEST_DIRECT_POST_ERROR")) {
      *bad = wr;
      return EIO;
    }
    auto& cq = *static_cast<Queue*>(qp->send_cq);
    const auto limit =
        pull ? std::min(local->endpoint->depth, Setting("KYTE_TEST_RTS_DEPTH", UINT8_MAX)) : local->direct_slots;
    assert(cq.pending_direct < local->direct_slots);
    assert(cq.pending_direct < limit);
    ++cq.pending_direct;
    for (int i = 0; i < wr->num_sge; ++i) {
      auto s = wr->sg_list[i];
      assert(Valid(s, qp->pd) && Valid({address, s.length, key}, peer->pd));
      if (pull) assert(access_flags.at(s.lkey) & IBV_ACCESS_LOCAL_WRITE);
      if (std::getenv("KYTE_TEST_DIRECT_STALL")) {
        // The QP destructor checks that every local source or destination remains pinned at teardown.
        borrowed_remote[key] = ep;
        local->pending.emplace_back(s, *reinterpret_cast<unsigned char*>(s.addr));
      } else {
        void* here = reinterpret_cast<void*>(s.addr);
        void* there = reinterpret_cast<void*>(address);
        std::memcpy(pull ? here : there, pull ? there : here, s.length);
        if (std::getenv("KYTE_TEST_DIRECT_CORRUPT")) *static_cast<char*>(pull ? here : there) ^= 1;
      }
      address += s.length;
    }
    if (!std::getenv("KYTE_TEST_DIRECT_STALL")) {
      Complete(qp->send_cq, wr->wr_id, pull ? IBV_WC_RDMA_READ : IBV_WC_RDMA_WRITE, 0,
               std::getenv("KYTE_TEST_DIRECT_CQE_ERROR") ? IBV_WC_REM_ACCESS_ERR : IBV_WC_SUCCESS);
    }
    return 0;
  }
  assert(wr && !wr->next && wr->num_sge == 1 && wr->opcode == IBV_WR_SEND && wr->send_flags == IBV_SEND_SIGNALED);
  if (std::getenv("KYTE_TEST_VERBS_HOLD_DMA")) {
    auto s = *wr->sg_list;
    assert(Valid(s, qp->pd) && s.length > 4);
    s.addr += 4;
    s.length -= 4;
    static_cast<Pair*>(qp)->pending.emplace_back(s, *reinterpret_cast<unsigned char*>(s.addr));
    return 0;
  }
  if (const char* error = std::getenv("KYTE_TEST_VERBS_SEND_ERROR")) {
    const auto status = std::strcmp(error, "timeout") == 0 ? IBV_WC_RETRY_EXC_ERR : IBV_WC_WR_FLUSH_ERR;
    Complete(qp->send_cq, wr->wr_id, IBV_WC_SEND, 0, status);
    return 0;
  }
  assert(!peer->slots.empty());
  auto slot = peer->slots.front();
  peer->slots.pop_front();
  const auto& s = *wr->sg_list;
  if (std::getenv("KYTE_TEST_DELAY_INLINE") && static_cast<Pair*>(qp)->endpoint->passive && s.length == 84)
    usleep(80'000);  // Deliver the CS control reply during the receipt-only grace window.
  assert(Valid(s, qp->pd) && Valid(slot.memory, peer->pd) && s.length <= slot.memory.length);
  std::memcpy(reinterpret_cast<void*>(slot.memory.addr), reinterpret_cast<void*>(s.addr), s.length);
  if (std::getenv("KYTE_TEST_DESCRIPTOR_DAMAGE") && !static_cast<Pair*>(qp)->endpoint->passive && s.length > 84)
    *reinterpret_cast<char*>(slot.memory.addr + s.length - 1) ^= 1;
  if (std::getenv("KYTE_TEST_VERBS_BAD_GRANT")) std::memset(reinterpret_cast<void*>(slot.memory.addr), 0xff, 4);
  const char* close = static_cast<Pair*>(qp)->endpoint->passive && s.length > sizeof(uint32_t)
                          ? std::getenv("KYTE_TEST_VERBS_CLOSE_AFTER_REPLY")
                          : nullptr;
  if (close && std::strcmp(close, "corrupt") == 0) *reinterpret_cast<char*>(slot.memory.addr + s.length - 1) ^= 1;
  Complete(peer->recv_cq, slot.id, IBV_WC_RECV, s.length);
  Complete(qp->send_cq, wr->wr_id, IBV_WC_SEND, 0);
  if (close) Disconnect(ep);
  return 0;
}
static int ReceiveSlot(ibv_qp* qp, ibv_recv_wr* wr, ibv_recv_wr** bad) {
  std::lock_guard guard(lock);
  assert(!wr->next && wr->num_sge == 1 && Valid(*wr->sg_list, qp->pd));
  if (static_cast<Pair*>(qp)->endpoint->disconnected) {
    *bad = wr;
    return ECONNRESET;
  }
  static_cast<Pair*>(qp)->slots.push_back({wr->wr_id, *wr->sg_list});
  return 0;
}
static int Poll(ibv_cq* cq, int n, ibv_wc* dst) {
  std::lock_guard guard(lock);
  auto& rows = static_cast<Queue*>(cq)->ready;
  int i = 0;
  while (!rows.empty() && i < n) {
    if (i && rows.front().status == IBV_WC_WR_FLUSH_ERR && std::getenv("KYTE_TEST_VERBS_SEPARATE_FLUSH")) break;
    if (rows.front().opcode == IBV_WC_RDMA_READ || rows.front().opcode == IBV_WC_RDMA_WRITE)
      --static_cast<Queue*>(cq)->pending_direct;
    dst[i++] = rows.front();
    rows.pop_front();
  }
  return i;
}
static int Arm(ibv_cq* cq, int) {
  std::lock_guard guard(lock);
  static_cast<Queue*>(cq)->armed = true;
  return 0;
}
static ibv_context* Context() {
  static ibv_context ctx = [] {
    ibv_context result{};
    result.ops.post_send = Send;
    result.ops.post_recv = ReceiveSlot;
    result.ops.poll_cq = Poll;
    result.ops.req_notify_cq = Arm;
    return result;
  }();
  return &ctx;
}
}  // namespace kytestore::tests::verbs
using namespace kytestore::tests::verbs;
extern "C" {
rdma_event_channel* rdma_create_event_channel() {
  auto* c = New<Channel>();
  c->fd = eventfd(0, EFD_NONBLOCK | EFD_SEMAPHORE);
  return c;
}
void rdma_destroy_event_channel(rdma_event_channel* channel) {
  auto* c = static_cast<Channel*>(channel);
  for (auto* event : c->events) delete event;
  close(c->fd);
  delete c;
}
int rdma_create_id(rdma_event_channel* ch, rdma_cm_id** id, void*, rdma_port_space) {
  std::lock_guard guard(lock);
  auto* ep = New<Endpoint>();
  ep->verbs = Context();
  ep->channel = ch;
  *id = ep;
  return 0;
}
int rdma_destroy_id(rdma_cm_id* id) {
  std::lock_guard guard(lock);
  auto* ep = static_cast<Endpoint*>(id);
  Disconnect(ep);
  if (ep->bound >= 0) {
    listeners.erase(ep->route.addr.src_sin.sin_port);
    close(ep->bound);
  }
  delete ep;
  return 0;
}
int rdma_bind_addr(rdma_cm_id* id, sockaddr* address) {
  auto* ep = static_cast<Endpoint*>(id);
  ep->bound = socket(AF_INET, SOCK_STREAM, 0);
  if (bind(ep->bound, address, sizeof(sockaddr_in))) return -1;
  socklen_t len = sizeof(sockaddr_in);
  return getsockname(ep->bound, &ep->route.addr.src_addr, &len);
}
int rdma_listen(rdma_cm_id* id, int) {
  std::lock_guard guard(lock);
  listeners.emplace(id->route.addr.src_sin.sin_port, static_cast<Endpoint*>(id));
  return 0;
}
int rdma_resolve_addr(rdma_cm_id* id, sockaddr*, sockaddr* remote, int) {
  std::lock_guard guard(lock);
  id->route.addr.dst_sin = *reinterpret_cast<sockaddr_in*>(remote);
  Push(static_cast<Endpoint*>(id), RDMA_CM_EVENT_ADDR_RESOLVED);
  return 0;
}
int rdma_resolve_route(rdma_cm_id* id, int) {
  std::lock_guard guard(lock);
  Push(static_cast<Endpoint*>(id), RDMA_CM_EVENT_ROUTE_RESOLVED);
  return 0;
}
int rdma_connect(rdma_cm_id* id, rdma_conn_param* params) {
  std::lock_guard guard(lock);
  if (const char* failure = std::getenv("KYTE_TEST_VERBS_DIAL_ONCE")) {
    const int code = std::atoi(failure);
    unsetenv("KYTE_TEST_VERBS_DIAL_ONCE");
    errno = code;
    return -1;
  }
  auto* ep = static_cast<Endpoint*>(id);
  auto it = listeners.find(ep->route.addr.dst_sin.sin_port);
  if (it == listeners.end()) {
    Push(ep, RDMA_CM_EVENT_REJECTED);
    return 0;
  }
  auto* child = New<Endpoint>();
  child->passive = true;
  child->channel = it->second->channel;
  child->verbs = ep->verbs;
  child->route.addr.src_sin = ep->route.addr.dst_sin;
  ep->peer = child;
  child->peer = ep;
  child->depth = params->responder_resources;
  Push(child, RDMA_CM_EVENT_CONNECT_REQUEST, params);
  return 0;
}
int rdma_migrate_id(rdma_cm_id* id, rdma_event_channel* channel) {
  std::lock_guard guard(lock);
  id->channel = channel;
  return 0;
}
int rdma_accept(rdma_cm_id* id, rdma_conn_param* params) {
  std::lock_guard guard(lock);
  auto* ep = static_cast<Endpoint*>(id);
  if (!ep->peer) {
    errno = ECONNRESET;
    return -1;
  }
  assert(params->initiator_depth <= ep->depth);
  ep->depth = params->initiator_depth;
  Push(ep->peer, RDMA_CM_EVENT_ESTABLISHED, params);
  if (std::getenv("KYTE_TEST_VERBS_STALL_ACCEPT"))
    unsetenv("KYTE_TEST_VERBS_STALL_ACCEPT");
  else
    Push(ep, RDMA_CM_EVENT_ESTABLISHED);
  return 0;
}
int rdma_reject(rdma_cm_id* id, const void*, uint8_t) {
  std::lock_guard guard(lock);
  if (auto* peer = static_cast<Endpoint*>(id)->peer) Push(peer, RDMA_CM_EVENT_REJECTED);
  return 0;
}
int rdma_disconnect(rdma_cm_id* id) {
  std::lock_guard guard(lock);
  Disconnect(static_cast<Endpoint*>(id));
  return 0;
}
int rdma_get_cm_event(rdma_event_channel* ch, rdma_cm_event** event) {
  std::lock_guard guard(lock);
  uint64_t value;
  if (read(ch->fd, &value, sizeof(value)) < 0) return -1;
  auto& events = static_cast<Channel*>(ch)->events;
  *event = events.front();
  events.pop_front();
  return 0;
}
int rdma_ack_cm_event(rdma_cm_event* e) {
  delete static_cast<Event*>(e);
  return 0;
}
int ibv_query_device(ibv_context*, ibv_device_attr* device) {
  if (std::getenv("KYTE_TEST_LEGACY_VERBS")) return EOPNOTSUPP;
  device->max_sge = Setting("KYTE_TEST_WRITE_SGE", 16);
  device->max_sge_rd = Setting("KYTE_TEST_READ_SGE", 16);
  device->max_qp_init_rd_atom = Setting("KYTE_TEST_READ_DEPTH", 4);
  device->max_qp_rd_atom = Setting("KYTE_TEST_RESPONDER_DEPTH", device->max_qp_init_rd_atom);
  device->max_cqe = Setting("KYTE_TEST_CQE", 128);
  device->max_qp_wr = Setting("KYTE_TEST_SQ_WR", 128);
  return 0;
}
int ibv_query_qp(ibv_qp* qp, ibv_qp_attr* attr, int mask, ibv_qp_init_attr*) {
  assert(mask == IBV_QP_MAX_QP_RD_ATOMIC);
  attr->max_rd_atomic = std::min(static_cast<Pair*>(qp)->endpoint->depth, Setting("KYTE_TEST_RTS_DEPTH", UINT8_MAX));
  return 0;
}
ibv_pd* ibv_alloc_pd(ibv_context* ctx) {
  auto* pd = New<ibv_pd>();
  pd->context = ctx;
  return pd;
}
int ibv_dealloc_pd(ibv_pd* pd) {
  delete pd;
  return 0;
}
ibv_mr* ibv_reg_mr(ibv_pd* pd, void* addr, size_t len, int access) {
  if ((access & (IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE)) && std::getenv("KYTE_TEST_EXPOSE_FAIL")) {
    errno = ENOMEM;
    return nullptr;
  }
  std::lock_guard guard(lock);
  if (const auto* after = std::getenv("KYTE_TEST_MAP_FAIL_AFTER"); after && access == IBV_ACCESS_LOCAL_WRITE) {
    if (!std::atoi(after)) {
      unsetenv("KYTE_TEST_MAP_FAIL_AFTER");
      errno = ENOMEM;
      return nullptr;
    }
    setenv("KYTE_TEST_MAP_FAIL_AFTER", "0", 1);
  }
  auto* mr = New<ibv_mr>();
  mr->addr = addr;
  mr->length = len;
  mr->pd = pd;
  mr->lkey = ++next_key;
  mr->rkey = mr->lkey;
  access_flags[mr->lkey] = access;
  regions.emplace(mr->lkey, mr);
  return mr;
}
ibv_mr* ibv_reg_mr_iova2(ibv_pd* pd, void* addr, size_t len, uint64_t iova, unsigned access) {
  // rdma-core dispatches dynamic access flags through this ABI even when they contain no optional bits.
  assert(iova == reinterpret_cast<uintptr_t>(addr));
  return ibv_reg_mr(pd, addr, len, int(access));
}
int ibv_dereg_mr(ibv_mr* mr) {
  std::lock_guard guard(lock);
  assert(!borrowed_remote.contains(mr->rkey));
  access_flags.erase(mr->lkey);
  regions.erase(mr->lkey);
  delete mr;
  return 0;
}
ibv_comp_channel* ibv_create_comp_channel(ibv_context* ctx) {
  auto* ch = New<Signals>();
  ch->context = ctx;
  ch->fd = eventfd(0, EFD_NONBLOCK | EFD_SEMAPHORE);
  return ch;
}
int ibv_destroy_comp_channel(ibv_comp_channel* ch) {
  close(ch->fd);
  delete static_cast<Signals*>(ch);
  return 0;
}
ibv_cq* ibv_create_cq(ibv_context* ctx, int entries, void*, ibv_comp_channel* ch, int) {
  if ((entries > 14 && std::getenv("KYTE_TEST_SMALL_CQ")) || unsigned(entries) > Setting("KYTE_TEST_CREATE_CQE", 128)) {
    errno = ENOMEM;
    return nullptr;
  }
  auto* q = New<Queue>();
  q->cqe = entries;
  q->context = ctx;
  q->channel = ch;
  static_cast<Signals*>(ch)->queue = q;
  return q;
}
int ibv_destroy_cq(ibv_cq* q) {
  delete static_cast<Queue*>(q);
  return 0;
}
int ibv_get_cq_event(ibv_comp_channel* ch, ibv_cq** cq, void** ctx) {
  uint64_t value;
  if (read(ch->fd, &value, sizeof(value)) < 0) return -1;
  *cq = static_cast<Signals*>(ch)->queue;
  *ctx = nullptr;
  return 0;
}
void ibv_ack_cq_events(ibv_cq*, unsigned) {}
int rdma_create_qp(rdma_cm_id* id, ibv_pd* pd, ibv_qp_init_attr* attr) {
  if ((attr->cap.max_send_wr > 5 && std::getenv("KYTE_TEST_SMALL_QP")) ||
      attr->cap.max_send_sge > Setting("KYTE_TEST_CREATE_SGE", 128)) {
    errno = EINVAL;
    return -1;
  }
  auto* pair = New<Pair>();
  pair->direct_slots = attr->cap.max_send_wr - 5;
  pair->send_sge = attr->cap.max_send_sge;
  pair->context = id->verbs;
  pair->pd = pd;
  pair->endpoint = static_cast<Endpoint*>(id);
  pair->send_cq = attr->send_cq;
  pair->recv_cq = attr->recv_cq;
  id->qp = pair;
  return 0;
}
void rdma_destroy_qp(rdma_cm_id* id) {
  std::lock_guard guard(lock);
  auto* qp = static_cast<Pair*>(id->qp);
  for (const auto& [sge, original] : qp->pending) {
    assert(Valid(sge, qp->pd));
    assert(*reinterpret_cast<unsigned char*>(sge.addr) == original);
  }
  delete qp;
  id->qp = nullptr;
}
}  // extern "C"
