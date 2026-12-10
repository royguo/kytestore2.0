#include "transport/rdma/connection.h"

namespace kytestore::wire::rdma {
QueuePairPlan QueuePairLimits::Select(const QueuePairOptions& options, unsigned modes) const {
  const unsigned pages = std::clamp(options.block_pages, 1U, kPlacementPages);
  const unsigned width = std::min({pages, send_sge, options.max_sge ? options.max_sge : pages});
  QueuePairPlan plan;
  if (!width || !direct_slots) return plan;
  // One contiguous remote range is the common case. Fragmented remote ranges may benefit from a deeper override.
  const auto depth = [&](unsigned sge) {
    const unsigned wanted = options.direct_depth ? options.direct_depth : (pages + sge - 1) / sge;
    return std::min({wanted, direct_slots, kPlacementPages});
  };
  if (modes & kPush) {
    plan.write_sge = width;
    plan.write_depth = depth(width);
  }
  if ((modes & kPull) && read_sge && read_depth && peer_depth) {
    plan.read_sge = std::min(width, read_sge);
    plan.read_depth = std::min({depth(plan.read_sge), read_depth, peer_depth});
  }
  return plan;
}

bool Connection::CreateQueues(unsigned peer_modes, unsigned peer_read_depth) {
  constexpr unsigned stream_cq = kReceives + kSends + 1;
  ibv_device_attr device{};
  if (!ibv_query_device(id_->verbs, &device) && device.max_sge > 0) {
    const auto positive = [](int v) { return unsigned(std::max(v, 0)); };
    device_ = {unsigned(device.max_sge), positive(device.max_sge_rd), positive(device.max_qp_init_rd_atom),
               peer_read_depth,
               std::min(positive(device.max_qp_wr - int(kSends)), positive(device.max_cqe - int(stream_cq)))};
    if (!budget_ && threshold_) {
      // The SDK exposes memory. Its own initiator SGE limit does not constrain a CS pulling from that memory.
      responder_depth_ = std::min({kPlacementPages, positive(device.max_qp_rd_atom),
                                   sdk_params_.direct_depth ? sdk_params_.direct_depth : kPlacementPages});
      modes_ = kPush | (responder_depth_ ? kPull : 0);
    }
  }
  auto available = device_;
  const auto policy = qp_options_.ForPeer(sdk_params_);
  for (;;) {
    qp_ = available.Select(policy, peer_modes);
    const unsigned slots = qp_.Slots(), width = qp_.SendSge();
    cq_ = ibv_create_cq(id_->verbs, stream_cq + slots, nullptr, events_, 0);
    if (!cq_) {
      if (!slots) return false;
      available.direct_slots = slots / 2;
      continue;
    }
    ibv_qp_init_attr attr{};
    attr.qp_type = IBV_QPT_RC;
    attr.send_cq = attr.recv_cq = cq_;
    attr.cap = {kSends + slots, kReceives, width, 1, 0};
    if (!rdma_create_qp(id(), pd_, &attr)) {
      if (attr.cap.max_send_wr < kSends || attr.cap.max_recv_wr < kReceives || !attr.cap.max_send_sge)
        return Fail(ENOBUFS);
      available.direct_slots = std::min(slots, attr.cap.max_send_wr - kSends);
      available.send_sge = std::min(width, attr.cap.max_send_sge);
      qp_ = available.Select(policy, peer_modes);
      if (budget_) modes_ = (qp_.write_depth ? kPush : 0) | (qp_.read_depth ? kPull : 0);
      return true;
    }
    if (!slots) return false;
    // Providers may reject a combination of individually supported caps. No WQEs exist yet. Shrink and
    // retry with a freshly sized CQ, including the stream-only QP when even one direct slot cannot be allocated.
    ibv_destroy_cq(cq_);
    cq_ = nullptr;
    if (slots > 1 || width == 1) available.direct_slots = slots / 2;
    if (width > 1) available.send_sge = width / 2;
  }
}
}  // namespace kytestore::wire::rdma
