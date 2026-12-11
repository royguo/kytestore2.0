#include "sdk/peer/runtime.h"

#include "protocol/topology/types.h"
#include "sdk/core/blob_runtime.h"
namespace kytestore::blob::peer {
bool Runtime::Configure(Options& o) {
  if (!o.advertise_ipv4 || o.read_only > 1) return false;
  if (!o.lease_ms) o.lease_ms = 9000;
  if (!o.timeout_ms) o.timeout_ms = 1000;
  if (!o.idle_ms) o.idle_ms = 30000;
  if (!o.route_cache_ms) o.route_cache_ms = 1000;
  o.route_cache_ms = std::min(o.route_cache_ms, o.lease_ms);
  if (!o.max_outbound) o.max_outbound = 32;
  if (!o.max_per_peer) o.max_per_peer = std::min<uint32_t>(2, o.max_outbound);
  if (!o.max_inbound) o.max_inbound = 64;
  if (!o.workers) o.workers = std::min<uint32_t>(4, o.max_inbound);
  if (!o.max_message_bytes) o.max_message_bytes = 1u << 20;
  return o.lease_ms >= 150 && o.lease_ms <= kyte::root::topology::kMaxLeaseMs && o.timeout_ms <= 60000 &&
         o.idle_ms <= 86400000 && o.max_outbound <= 4096 && o.max_per_peer <= o.max_outbound && o.max_inbound <= 4096 &&
         o.workers <= std::min<uint32_t>(32, o.max_inbound) && o.max_message_bytes <= (16u << 20);
}
bool Runtime::Live() const { return !stopping_ && SystemUtil::MonotonicMillis() < expires_.load(); }
Status Runtime::Start() {
  // Bind before publishing an address. Workers refuse traffic until the grant is visible locally.
  if (auto s = listener_.Start(options_, [this](int fd) { return Receive(fd); }); s.code) return s;
  auto start = SystemUtil::MonotonicMillis();
  auto status = kytestore_blob_topology_join(&client_, scope_.Native(), options_.advertise_ipv4, listener_.Port(),
                                             options_.read_only, options_.lease_ms, &ticket_);
  if (status.code) return status;
  expires_ = start + ticket_.remaining_ms;
  if (!Live()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  heartbeat_ = std::thread(&Runtime::Heartbeat, this);
  return {};
}
void Runtime::Stop() noexcept {
  stopping_ = true;
  changed_.notify_all();
  listener_.Stop();
  if (heartbeat_.joinable()) heartbeat_.join();
  if (ticket_.sdk_id) kytestore_blob_topology_leave(&client_, scope_.Native(), &ticket_);
}
void Runtime::Heartbeat() noexcept {
  const auto period = options_.lease_ms / 3;
  const auto tick = std::min({period, options_.idle_ms, uint32_t(500)});
  uint64_t next = SystemUtil::MonotonicMillis() + period;
  while (!stopping_) {
    std::unique_lock lock(mutex_);
    if (changed_.wait_for(lock, std::chrono::milliseconds(tick), [this] { return stopping_.load(); })) break;
    lock.unlock();
    pool_.Sweep();
    auto start = SystemUtil::MonotonicMillis();
    if (start < next) continue;
    auto s = kytestore_blob_topology_renew(&client_, scope_.Native(), &ticket_);
    if (!s.code)
      expires_ = start + ticket_.remaining_ms;
    else if (s.code == KYTESTORE_CLOSED || s.code == KYTESTORE_CONFLICT) {
      expires_ = 0;
      next = UINT64_MAX;
      continue;  // Keep retiring idle sockets after RS has permanently closed this membership.
    }
    next = start + (s.code ? std::min(period, uint32_t(250)) : period);
  }
}
Status Runtime::Resolve(uint64_t id, const Deadline& d, Member& result) {
  const auto cached = [&]() -> Status {
    auto now = SystemUtil::MonotonicMillis();
    std::lock_guard lock(mutex_);
    if (now < cached_until_) {
      auto it = std::lower_bound(members_.begin(), members_.end(), id,
                                 [](const auto& m, uint64_t n) { return m.sdk_id < n; });
      if (it != members_.end() && it->sdk_id == id) {
        result = *it;
        return {};
      }
      if (now < negative_until_) return {KYTESTORE_NOT_FOUND, 0};
    }
    return {KYTESTORE_BUSY, 0};
  };
  if (auto hit = cached(); hit.code != KYTESTORE_BUSY) return hit;
  std::unique_lock refresh(refresh_, std::defer_lock);
  if (!refresh.try_lock_for(std::chrono::microseconds(d.Remaining()))) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  if (auto hit = cached(); hit.code != KYTESTORE_BUSY) return hit;
  if (d.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, 0};
  auto& roots = client_.runtime->directory.Roots();
  kyte::root::topology::Request request{};
  request.op = kyte::root::topology::Op::List;
  request.ns = scope_.namespace_id;
  request.shards = scope_.shard_count;
  request.group = scope_.group;
  kyte::root::topology::Reply reply;
  const auto start = SystemUtil::MonotonicMillis();
  auto s = roots.PluginTopology(request, reply, d.Remaining());
  if (!s.ok()) return {static_cast<kytestore_status_t>(s.code), static_cast<kytestore_status_t>(s.cause)};
  std::lock_guard lock(mutex_);
  members_ = std::move(reply.members);
  cached_until_ = start + options_.route_cache_ms;
  auto it =
      std::lower_bound(members_.begin(), members_.end(), id, [](const auto& m, uint64_t n) { return m.sdk_id < n; });
  if (it == members_.end() || it->sdk_id != id) {
    negative_until_ = start + std::min(options_.route_cache_ms, uint32_t(25));
    return {KYTESTORE_NOT_FOUND, 0};
  }
  negative_until_ = 0;
  result = *it;
  return {};
}
kytestore_peer_info_t Runtime::Info() {
  kytestore_peer_info_t info{ticket_.sdk_id, ticket_.shard_id, listener_.Port()};
  pool_.Inspect(info);
  return info;
}
Status Runtime::Call(uint64_t dest, std::string_view req, std::string& out) {
  if (!dest) return {KYTESTORE_INVALID_ARGUMENT, 0};
  if (req.size() > options_.max_message_bytes) return {KYTESTORE_REQUEST_TOO_LARGE, 0};
  if (!Live()) return {KYTESTORE_CLOSED, 0};
  Deadline deadline(uint64_t(options_.timeout_ms) * 1000);
  Member m{};
  if (auto s = Resolve(dest, deadline, m); s.code) return s;
  if (!Live()) return {KYTESTORE_CLOSED, 0};
  Message msg{client_.runtime->directory.Roots().cluster_id(),
              scope_.namespace_id,
              scope_.group,
              ticket_.sdk_id,
              dest,
              0,
              static_cast<uint32_t>(req.size())};
  return pool_.Call(m, msg, req, deadline, out);
}
bool Runtime::Receive(int fd) {
  // Reject mismatched routing identity before allocating a body or entering plugin code.
  Deadline d(uint64_t(options_.timeout_ms) * 1000);
  Wire::Frame header;
  Message msg;
  if (!Live() || !Transfer::Transfer(fd, header, false, d) || !Wire::DecodeRequest(header, msg) ||
      msg.cluster != client_.runtime->directory.Roots().cluster_id() || msg.ns != scope_.namespace_id ||
      msg.group != scope_.group || msg.destination != ticket_.sdk_id || msg.size > options_.max_message_bytes)
    return false;
  Member sender{};
  if (Resolve(msg.source, d, sender).code) return false;
  std::string data(msg.size, '\0');
  if (!Transfer::Transfer(fd, data, false, d) || d.Expired() || !Live()) return false;
  kytestore_peer_reply_t reply{{}, options_.max_message_bytes};
  auto status = handler_(context_, msg.source, {data.data(), data.size()}, &reply);
  if (!client::IsValidCode(status.code) || !client::IsValidCode(status.cause_code)) status = {KYTESTORE_INTERNAL, 0};
  if (status.code) reply.bytes.clear();
  Wire::EncodeResponse(header, msg.id, status, reply.bytes.size());
  return Transfer::Transfer(fd, header, true, d) && Transfer::Transfer(fd, reply.bytes, true, d);
}
}  // namespace kytestore::blob::peer
