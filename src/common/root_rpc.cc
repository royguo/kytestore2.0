#include "protocol/root_rpc.h"

#include "common/system_util.h"

namespace kyte::root {
Result RootWire::Encode(const Request& req, Frame& frame) {
  if (req.op == Request::Discover) {
    if (req.page.limit > DiskPage::kDefaultEntries ||
        ((!req.after.ip.empty() || req.after.port) && !MembershipPolicy::ValidEndpoint(req.after)))
      return {Code::kInvalidArgument, "invalid discovery cursor"};
    EncodeFields(frame, kPrefix, {"DISCOVER", req.after.ip, req.after.port, req.page.limit, req.namespace_id});
    return {};
  }
  if (req.op == Request::Inventory) {
    const auto& p = req.inventory;
    auto status = MembershipPolicy::Validate(p);
    if (status.ok()) EncodeFields(frame, kPrefix, {"INVENTORY", p.role, p.after, p.after_port, p.limit, p.cluster_id});
    return status;
  }
  if (!req.namespace_id) return {Code::kNamespaceMismatch, "missing namespace for scoped RootServer operation"};
  if (req.op == Request::Policy) {
    const auto& p = req.disk_policy;
    auto status = MembershipPolicy::Validate(p);
    if (status.ok())
      EncodeFields(frame, kPrefix,
                   {"POLICY", p.disk_id, p.ip, p.node_id, p.desired ? DiskPolicy::Name(*p.desired) : "get",
                    p.expected_revision, p.token, req.namespace_id});
    return status;
  }
  if (req.op == Request::PublishMeta) {
    const auto& m = req.meta;
    auto valid = MembershipPolicy::Validate(m);
    if (valid.ok())
      EncodeFields(frame, kPrefix,
                   {"META", m.endpoint.ip, m.endpoint.port, m.instance_id, m.heartbeat_sn, m.interval_seconds,
                    m.dashboard, req.namespace_id});
    return valid;
  }
  if (req.op == Request::List) {
    auto result = MembershipPolicy::Validate(req.page);
    if (result.ok())
      EncodeFields(frame, kPrefix,
                   {"LIST", req.page.after_disk_id, req.page.limit, unsigned(req.page.view), req.namespace_id});
    return result;
  }
  const auto& r = req.report;
  if (!kytestore::SystemUtil::ValidStorageId(r.node_id) || !kytestore::SystemUtil::ValidStorageId(r.disk_ids.front()))
    return {Code::kInvalidArgument, "invalid membership identities"};
  if (req.op == Request::Report) {
    auto check = MembershipPolicy::Validate(r);
    if (!check.ok()) return check;
    if (!req.session && r.attempt_id.empty()) return {Code::kInvalidArgument, "missing registration attempt"};
    EncodeFields(
        frame, kPrefix,
        {"REPORT", r.node_id, r.disk_ids.front(), r.endpoint.ip, r.endpoint.port, r.interval_seconds, req.session,
         r.attempt_id, r.heartbeat_sn, unsigned(r.accepts_new_groups), r.dashboard, req.namespace_id});
  } else {
    EncodeFields(frame, kPrefix, {"RESOLVE", r.node_id, r.disk_ids.front(), req.namespace_id});
  }
  return {};
}
Result RootWire::Decode(const Frame& frame, Request& out) {
  Fields f{};
  auto n = Split(frame, f);
  Request req{};
  if (n < 3 || f[0] != kPrefix || !kytestore::SystemUtil::ParseUnsigned(f[n - 1], req.namespace_id))
    return {Code::kProtocolError, "invalid RootServer protocol or namespace"};
  --n;  // Remaining fields exclude the common namespace suffix.
  if (f[1] == "DISCOVER" && n == 5) {
    req.op = Request::Discover;
    uint64_t port = 0;
    if (!kytestore::SystemUtil::ParseUnsigned(f[3], port) || port > UINT16_MAX ||
        !kytestore::SystemUtil::ParseUnsigned(f[4], req.page.limit) || req.page.limit > DiskPage::kDefaultEntries)
      return {Code::kInvalidArgument, "invalid discovery page"};
    req.after = {std::string(f[2]), static_cast<uint16_t>(port)};
    if ((!f[2].empty() || port) && !MembershipPolicy::ValidEndpoint(req.after))
      return {Code::kInvalidArgument, "invalid discovery cursor"};
    out = std::move(req);
    return {};
  }
  if (f[1] == "INVENTORY" && n == 6) {
    req.op = Request::Inventory;
    auto& p = req.inventory;
    p.cluster_id = req.namespace_id;
    req.namespace_id = 0;
    p.role = f[2];
    p.after = f[3];
    uint64_t port;
    if (!kytestore::SystemUtil::ParseUnsigned(f[4], port) || port > UINT16_MAX ||
        !kytestore::SystemUtil::ParseUnsigned(f[5], p.limit))
      return {Code::kInvalidArgument, "invalid inventory cursor"};
    p.after_port = static_cast<uint16_t>(port);
    auto status = MembershipPolicy::Validate(p);
    if (status.ok()) out = std::move(req);
    return status;
  }
  if (!req.namespace_id) return {Code::kNamespaceMismatch, "missing namespace for scoped RootServer operation"};
  if (f[1] == "POLICY" && n == 8) {
    req.op = Request::Policy;
    auto& p = req.disk_policy;
    p.disk_id = f[2];
    p.ip = f[3];
    p.node_id = f[4];
    p.desired = DiskPolicy::Parse(f[5]);
    p.token = f[7];
    if ((!p.desired && f[5] != "get") || !kytestore::SystemUtil::ParseUnsigned(f[6], p.expected_revision))
      return {Code::kInvalidArgument, "invalid disk policy or revision"};
    auto status = MembershipPolicy::Validate(p);
    if (status.ok()) out = std::move(req);
    return status;
  }
  if (f[1] == "META" && n == 8) {
    req.op = Request::PublishMeta;
    auto& m = req.meta;
    uint64_t port = 0;
    if (!kytestore::SystemUtil::ParseUnsigned(f[3], port) || port > UINT16_MAX ||
        !kytestore::SystemUtil::ParseUnsigned(f[5], m.heartbeat_sn) ||
        !kytestore::SystemUtil::ParseUnsigned(f[6], m.interval_seconds))
      return {Code::kInvalidArgument, "invalid MetaServer report fields"};
    m.endpoint = {std::string(f[2]), static_cast<uint16_t>(port)};
    m.instance_id = f[4];
    m.dashboard = f[7];
    auto status = MembershipPolicy::Validate(m);
    if (status.ok()) out = std::move(req);
    return status;
  }
  if (n == 5 && f[1] == "LIST" && (f[4] == "0" || f[4] == "1" || f[4] == "2")) {
    req.op = Request::List;
    req.page.after_disk_id = f[2];
    req.page.view = static_cast<DiskPage::View>(f[4].front() - '0');
    if (!kytestore::SystemUtil::ParseUnsigned(f[3], req.page.limit))
      return {Code::kInvalidArgument, "invalid disk page size"};
    auto valid = MembershipPolicy::Validate(req.page);
    if (valid.ok()) out = std::move(req);
    return valid;
  }
  if (!kytestore::SystemUtil::ValidStorageId(f[2]) || !kytestore::SystemUtil::ValidStorageId(f[3]))
    return {Code::kProtocolError, "invalid membership frame or identities"};
  auto& r = req.report;
  r.node_id = f[2];
  r.disk_ids[0] = f[3];
  if (n == 4 && f[1] == "RESOLVE")
    req.op = Request::Resolve;
  else if (n == 12 && f[1] == "REPORT") {
    req.op = Request::Report;
    uint64_t port;
    if (!kytestore::SystemUtil::ParseUnsigned(f[5], port) || port > UINT16_MAX ||
        !kytestore::SystemUtil::ParseUnsigned(f[6], r.interval_seconds) ||
        !kytestore::SystemUtil::ParseUnsigned(f[7], req.session) ||
        !kytestore::SystemUtil::ParseUnsigned(f[9], r.heartbeat_sn) || (f[10] != "0" && f[10] != "1"))
      return {Code::kInvalidArgument, "invalid numeric membership field"};
    r.endpoint = {std::string(f[4]), static_cast<uint16_t>(port)};
    r.dashboard = f[11];
    r.attempt_id = f[8];
    r.accepts_new_groups = f[10] == "1";
    if (!req.session && r.attempt_id.empty()) return {Code::kInvalidArgument, "missing registration attempt"};
    auto result = MembershipPolicy::Validate(r);
    if (!result.ok()) return result;
  } else
    return {Code::kProtocolError, "unknown membership operation or field count"};
  out = std::move(req);
  return {};
}
void RootWire::EncodeInventoryReply(const Result& status, uint64_t cluster_id, size_t count, Frame& frame) {
  EncodeFields(frame, kPrefix,
               {"INVENTORY_REPLY", unsigned(status.code), cluster_id, count, kytestore::client::CodeName(status.code)});
}
void RootWire::Encode(const InventoryEntry& e, Frame& frame) {
  EncodeFields(frame, kPrefix,
               {"TARGET", e.node, e.disk, e.rpc.ip, e.rpc.port, e.dashboard, e.remaining_us, e.seen_us, e.access,
                unsigned(e.accepts)});
}
void RootWire::Encode(const LiveDisk& d, Frame& frame) {
  EncodeFields(frame, kPrefix,
               {"DISK", d.node_id, d.disk_id, d.endpoint.ip, d.endpoint.port, d.session, unsigned(d.accepts_new_groups),
                d.remaining_lease_us, DiskPolicy::Name(d.access), d.policy_revision});
}
Result RootWire::Decode(const Frame& frame, LiveDisk& out) {
  Fields f{};
  uint64_t port, session, remaining;
  if (Split(frame, f) != 11 || f[0] != kPrefix || f[1] != "DISK" || !kytestore::SystemUtil::ValidStorageId(f[2]) ||
      !kytestore::SystemUtil::ValidStorageId(f[3]) || !kytestore::SystemUtil::ParseUnsigned(f[5], port) ||
      port > UINT16_MAX || !kytestore::SystemUtil::ParseUnsigned(f[6], session) || (f[7] != "0" && f[7] != "1") ||
      !kytestore::SystemUtil::ParseUnsigned(f[8], remaining))
    return {Code::kProtocolError, "invalid disk record"};
  LiveDisk d{std::string(f[2]), std::string(f[3]), {std::string(f[4]), static_cast<uint16_t>(port)},
             session,           f[7] == "1",       remaining};
  const auto mode = DiskPolicy::Parse(f[9]);
  if (!mode || (*mode != DiskAccess::Active && d.accepts_new_groups) ||
      !kytestore::SystemUtil::ParseUnsigned(f[10], d.policy_revision))
    return {Code::kProtocolError, "invalid directory disk policy"};
  d.access = *mode;
  if (!(d.access != DiskAccess::Active && !d.session && !remaining && d.endpoint.ip.empty() && !port) &&
      (!d.session || !MembershipPolicy::ValidEndpoint(d.endpoint)))
    return {Code::kProtocolError, "invalid disk endpoint"};
  out = std::move(d);
  return {};
}
void RootWire::Encode(const ChunkServerEndpoint& endpoint, Frame& frame) {
  EncodeFields(frame, kPrefix, {"MS", endpoint.ip, endpoint.port});
}
Result RootWire::Decode(const Frame& frame, ChunkServerEndpoint& out) {
  Fields f{};
  uint64_t port;
  if (Split(frame, f) != 4 || f[0] != kPrefix || f[1] != "MS" || !kytestore::SystemUtil::ParseUnsigned(f[3], port) ||
      port > UINT16_MAX)
    return {Code::kProtocolError, "invalid MetaServer directory record"};
  ChunkServerEndpoint endpoint{std::string(f[2]), static_cast<uint16_t>(port)};
  if (!MembershipPolicy::ValidEndpoint(endpoint)) return {Code::kProtocolError, "invalid MetaServer directory address"};
  out = std::move(endpoint);
  return {};
}
void RootWire::Encode(const Reply& reply, Frame& frame) {
  const auto& h = reply.heartbeat;
  size_t used =
      EncodeFields(frame, kPrefix,
                   {"REPLY", static_cast<unsigned>(h.status.code), h.session, h.retry_after_us, reply.endpoint.ip,
                    reply.endpoint.port, h.remaining_lease_us, reply.count, reply.namespace_id, EncodeHint(h.status),
                    static_cast<unsigned>(h.status.cause), DiskPolicy::Name(h.policy.access), h.policy.revision, ""});
  for (char c : h.status.message) {
    if (used == frame.size() - 1) break;
    frame[used++] = static_cast<unsigned char>(c) < 32 ? ' ' : c;
  }
}
Result RootWire::Decode(const Frame& frame, Reply& out) {
  Fields f{};
  Reply r{};
  uint64_t code, port, cause;
  if (Split(frame, f) != 15 || f[0] != kPrefix || f[1] != "REPLY" ||
      !kytestore::SystemUtil::ParseUnsigned(f[2], code) || !kytestore::client::IsValidCode(code) ||
      !kytestore::SystemUtil::ParseUnsigned(f[3], r.heartbeat.session) ||
      !kytestore::SystemUtil::ParseUnsigned(f[4], r.heartbeat.retry_after_us) ||
      !kytestore::SystemUtil::ParseUnsigned(f[6], port) || port > UINT16_MAX ||
      !kytestore::SystemUtil::ParseUnsigned(f[7], r.heartbeat.remaining_lease_us) ||
      !kytestore::SystemUtil::ParseUnsigned(f[8], r.count) || r.count > DiskPage::kMaxEntries || (code && r.count) ||
      !kytestore::SystemUtil::ParseUnsigned(f[9], r.namespace_id) || (!code && !r.namespace_id) ||
      !kytestore::SystemUtil::ParseUnsigned(f[11], cause) || !kytestore::client::IsValidCode(cause))
    return {Code::kProtocolError, "invalid membership reply"};
  auto mode = DiskPolicy::Parse(f[12]);
  if (!mode || !kytestore::SystemUtil::ParseUnsigned(f[13], r.heartbeat.policy.revision))
    return {Code::kProtocolError, "invalid disk policy in membership reply"};
  r.heartbeat.policy.access = *mode;
  r.heartbeat.status = {static_cast<Code>(code), std::string(f[14])};
  r.heartbeat.status.cause = static_cast<Code>(cause);
  if (!DecodeHint(f[10], r.heartbeat.status)) return {Code::kProtocolError, "invalid membership reply evidence"};
  r.endpoint = {std::string(f[5]), static_cast<uint16_t>(port)};
  out = std::move(r);
  return {};
}
}  // namespace kyte::root
