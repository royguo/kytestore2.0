#include <unistd.h>

#include <bit>

#include "transport/chunk_iovec.h"
#include "transport/rdma/connection.h"

namespace kytestore::wire::rdma {
static uint32_t DescriptorCrc(const Header& h, const Descriptor::Bytes& bytes, unsigned count) {
  auto seed = kyte::v2::local::Crc32c({reinterpret_cast<const char*>(h.data()), h.size()});
  return kyte::v2::local::ExtendCrc32c(seed, {reinterpret_cast<const char*>(bytes.data()), count * 16U});
}
void Descriptor::Encode(const Header& h, Bytes& bytes) const {
  for (unsigned i = 0; i < count; ++i) {
    FrameCodec::Encode(bytes, 2 * i, ranges[i].address);
    FrameCodec::Encode(bytes, 2 * i + 1, (uint64_t(ranges[i].length) << 32) | ranges[i].key);
  }
  const uint32_t crc = htonl(DescriptorCrc(h, bytes, count));
  std::memcpy(bytes.data() + count * 16, &crc, sizeof(crc));
}
bool Descriptor::Decode(const Header& h, const Bytes& bytes, unsigned n, uint64_t length) {
  if (!n || n > ranges.size()) return false;
  uint32_t crc;
  std::memcpy(&crc, bytes.data() + n * 16, sizeof(crc));
  if (ntohl(crc) != DescriptorCrc(h, bytes, n)) return false;
  for (unsigned i = 0; i < n; ++i) {
    const auto address = FrameCodec::Decode(bytes, 2 * i), packed = FrameCodec::Decode(bytes, 2 * i + 1);
    const auto len = uint32_t(packed >> 32);
    if (!address || !len || len > length || address > UINT64_MAX - len) return false;
    ranges[i] = {address, len, uint32_t(packed)};
    length -= len;
  }
  if (length) return false;
  count = n;
  return true;
}
bool SupportsDirect(photon::net::ISocketStream* s, bool append) { return static_cast<Connection*>(s)->direct(append); }
bool Eligible(photon::net::ISocketStream* s, size_t bytes, bool append) {
  return static_cast<Connection*>(s)->Eligible(bytes, append);
}
bool Exposure::Prepare(photon::net::ISocketStream* s, std::span<const iovec> buffers, bool append) {
  auto& conn = *static_cast<Connection*>(s);
  if (!conn.direct(append) || conn.exposure_ || buffers.empty() || buffers.size() > ranges.size()) return false;
  if (!append && DisjointPrefix(buffers) != buffers.size()) return false;
  connection_ = &conn;
  conn.exposure_ = this;
  // Only this RPC can use the rkeys. Caller allocations may be freed or remapped as soon as the SDK returns.
  const int access = append ? IBV_ACCESS_REMOTE_READ : IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE;
  for (auto [base, len] : buffers) {
    if (!len) continue;
    auto* mr = ibv_reg_mr(conn.pd_, base, len, access);
    if (!mr) {
      conn.Fallback();
      Release();
      return false;
    }
    ++conn.counters_.registrations;
    regions_[count] = mr;
    ranges[count++] = {reinterpret_cast<uintptr_t>(base), uint32_t(len), mr->rkey};
  }
  return count != 0;
}
void Exposure::Release() {
  if (!connection_) return;
  if (published_) {
    connection_->Fail(ECONNRESET);
    connection_->StopDma();
  }
  while (count)
    if (ibv_dereg_mr(regions_[--count])) std::terminate();
  connection_->exposure_ = nullptr;
  connection_ = nullptr;
}
Exposure::~Exposure() { Release(); }
bool RegistrationBudget::Take(size_t bytes) {
  if (!Fits(bytes)) return false;
  while (bytes > available_) idle_->Reset();
  available_ -= bytes;
  return true;
}
void RegistrationBudget::Park(LocalMapping& mapping) {
  mapping.next = idle_;
  if (idle_) idle_->link = &mapping.next;
  idle_ = &mapping;
  mapping.link = &idle_;
  reclaimable_ += mapping.charged;
}
void RegistrationBudget::Activate(LocalMapping& mapping) {
  if (!mapping.link) return;
  *mapping.link = mapping.next;
  if (mapping.next) mapping.next->link = mapping.link;
  mapping.link = nullptr;
  mapping.next = nullptr;
  reclaimable_ -= mapping.charged;
}
void LocalMapping::Reset() {
  if (!mr) return;
  budget->Activate(*this);
  if (ibv_dereg_mr(mr)) std::terminate();
  mr = nullptr;
  budget->Give(charged);
}
std::shared_ptr<LocalMapping> Connection::Map(iovec backing, memory::DmaMappingSlot* slot) {
  if (slot) {
    auto prior = std::dynamic_pointer_cast<LocalMapping>(*slot);
    if (prior && prior->mr && prior->mr->pd == pd_) {
      budget_->Activate(*prior);
      ++counters_.cache_hits;
      return prior;
    }
    slot->reset();  // An exclusive loan may have moved to another PD.
  }
  auto mapping = std::make_shared<LocalMapping>();
  static const size_t page = size_t(sysconf(_SC_PAGESIZE));
  const size_t charge =
      ((reinterpret_cast<uintptr_t>(backing.iov_base) % page + backing.iov_len + page - 1) / page) * page;
  if (slot) {
    auto& candidate = mappings_[next_mapping_++ % mappings_.size()];
    if (auto old = candidate.lock()) old->Reset();
    candidate.reset();
  }
  if (!budget_->Take(charge)) return {};
  mapping->mr = ibv_reg_mr(pd_, backing.iov_base, backing.iov_len, int(IBV_ACCESS_LOCAL_WRITE));
  if (!mapping->mr) {
    budget_->Give(charge);
    return {};
  }
  ++counters_.registrations;
  mapping->charged = charge;
  mapping->budget = budget_;
  if (slot) {
    mappings_[(next_mapping_ - 1) % mappings_.size()] = mapping;
    *slot = mapping;
  }
  return mapping;
}
Placement Connection::Transfer(RemoteCursor& remote, iovec backing, memory::DmaMappingSlot* slot,
                               std::span<const iovec> pages, bool pull, const Deadline& deadline) {
  if (pull && !qp_.read_depth) {
    Fallback();
    return Placement::Inline;
  }
  auto mapping = Map(backing, slot);
  if (!mapping) {
    Fallback();
    return Placement::Inline;
  }
  // WQEs may still reference this block when a CQ error or timeout arrives. Remove the QP synchronously before
  // returning the loan. Only the intermediate inline request or the final business reply can advance the SDK.
  auto abort = [&] {
    StopDma();
    return Placement::Failed;
  };
  const unsigned width = pull ? qp_.read_sge : qp_.write_sge, limit = pull ? qp_.read_depth : qp_.write_depth;
  size_t local_offset = 0;
  while (!pages.empty()) {
    if (deadline.Expired()) Fail(ETIMEDOUT);
    if (failure_) return abort();
    while (outstanding_ >= limit) {
      ++counters_.direct_waits;
      if (!Progress(deadline) || failure_) return abort();
    }
    const auto& range = remote.descriptor.ranges[remote.index];
    const uint64_t address = range.address + remote.offset;
    uint32_t remaining = range.length - remote.offset;
    std::array<ibv_sge, kPlacementPages> scatter;
    unsigned n = 0, bytes = 0;
    while (remaining && n < width && !pages.empty()) {
      auto [base, length] = pages.front();
      auto take = uint32_t(std::min<size_t>(remaining, length - local_offset));
      scatter[n++] = {reinterpret_cast<uintptr_t>(base) + local_offset, take, mapping->mr->lkey};
      remaining -= take;
      bytes += take;
      local_offset += take;
      if (local_offset == length) {
        pages = pages.subspan(1);
        local_offset = 0;
      }
    }
    const unsigned index = std::countr_zero(~direct_slots_);
    ibv_send_wr wr{}, *bad = nullptr;
    wr.wr_id = kReceives + kSends + index;
    wr.sg_list = scatter.data();
    wr.num_sge = n;
    wr.opcode = pull ? IBV_WR_RDMA_READ : IBV_WR_RDMA_WRITE;
    wr.send_flags = IBV_SEND_SIGNALED;
    wr.wr.rdma.remote_addr = address;
    wr.wr.rdma.rkey = range.key;
    if (const int rc = ibv_post_send(id_->qp, &wr, &bad)) {
      Fail(rc);
      return abort();
    }
    ++(pull ? counters_.read_wr : counters_.write_wr);
    direct_slots_ |= uint64_t{1} << index;
    ++outstanding_;
    posted_bytes_[index] = bytes;
    remote.offset += bytes;
    if (!remaining) {
      ++remote.index;
      remote.offset = 0;
    }
  }
  while (outstanding_)
    if (!Progress(deadline) || failure_) return abort();
  if (slot) budget_->Park(*mapping);
  return Placement::Complete;
}
}  // namespace kytestore::wire::rdma
