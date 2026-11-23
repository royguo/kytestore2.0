#include "kyte/protocol/root_rpc.h"
#include "kytestore/system_util.h"
#include <algorithm>

namespace kyte::root {
size_t RootWire::Split(const Frame& frame, Fields& fields) {
  auto zero = std::find(frame.begin(), frame.end(), '\0');
  if (zero == frame.end() || std::any_of(zero, frame.end(), [](char c){ return c != 0; })) return 0;
  std::string_view text(frame.data(), static_cast<size_t>(zero-frame.begin()));
  for (size_t i=0; i<fields.size(); ++i) {
    auto sep = text.find('\t');
    fields[i] = text.substr(0,sep);
    if (sep == text.npos) return i+1;
    text.remove_prefix(sep+1);
  }
  return 0;
}
void RootWire::Finish(const std::string& text, Frame& frame) {
  frame.fill(0);
  text.copy(frame.data(), frame.size()-1);
}
Result RootWire::Encode(const Request& req, Frame& frame) {
  const auto& r = req.report;
  if (!kytestore::SystemUtil::ValidStorageId(r.node_id) || !kytestore::SystemUtil::ValidStorageId(r.disk_ids.front()))
    return {Code::kInvalidArgument,"invalid membership identities"};
  std::string text(kPrefix);
  text += req.op == Request::Report ? "\tREPORT\t" : "\tRESOLVE\t";
  text += r.node_id + '\t' + r.disk_ids.front();
  if (req.op == Request::Report) {
    auto check = MembershipPolicy::Validate(r);
    if (!check.ok()) return check;
    if (!req.session && r.attempt_id.empty()) return {Code::kInvalidArgument,"missing registration attempt"};
    text += '\t' + r.endpoint.ip + '\t' + std::to_string(r.endpoint.port) + '\t' + std::to_string(r.interval_seconds) +
            '\t' + std::to_string(req.session) + '\t' + r.attempt_id + '\t' + std::to_string(r.heartbeat_sn);
  }
  Finish(text, frame);
  return {};
}
Result RootWire::Decode(const Frame& frame, Request& out) {
  Fields f{};
  const auto n = Split(frame,f);
  if (f[0] != kPrefix || !kytestore::SystemUtil::ValidStorageId(f[2]) || !kytestore::SystemUtil::ValidStorageId(f[3]))
    return {Code::kProtocolError,"invalid membership frame or identities"};
  Request req{};
  auto& r = req.report;
  r.node_id = f[2]; r.disk_ids[0] = f[3];
  if (n == 4 && f[1] == "RESOLVE") req.op = Request::Resolve;
  else if (n == 10 && f[1] == "REPORT") {
    req.op = Request::Report;
    uint64_t port;
    if (!kytestore::SystemUtil::ParseUnsigned(f[5],port) || port > UINT16_MAX ||
        !kytestore::SystemUtil::ParseUnsigned(f[6],r.interval_seconds) ||
        !kytestore::SystemUtil::ParseUnsigned(f[7],req.session) || !kytestore::SystemUtil::ParseUnsigned(f[9],r.heartbeat_sn))
      return {Code::kInvalidArgument,"invalid numeric membership field"};
    r.endpoint = {std::string(f[4]),static_cast<uint16_t>(port)};
    r.attempt_id = f[8];
    if (!req.session && r.attempt_id.empty()) return {Code::kInvalidArgument,"missing registration attempt"};
    auto result = MembershipPolicy::Validate(r);
    if (!result.ok()) return result;
  } else return {Code::kProtocolError,"unknown membership operation or field count"};
  out = std::move(req);
  return {};
}
void RootWire::Encode(const Reply& reply, Frame& frame) {
  const auto& h = reply.heartbeat;
  std::string text = std::string(kPrefix) + "\tREPLY\t" + std::to_string(static_cast<unsigned>(h.status.code)) + '\t' +
                     std::to_string(h.session) + '\t' + std::to_string(h.retry_after_us) + '\t' + reply.endpoint.ip +
                     '\t' + std::to_string(reply.endpoint.port) + '\t';
  for (char c : h.status.message) {
    if (text.size() >= frame.size()-1) break;
    text += static_cast<unsigned char>(c)<32 ? ' ' : c;
  }
  Finish(text,frame);
}
Result RootWire::Decode(const Frame& frame, Reply& out) {
  Fields f{};
  Reply r{};
  uint64_t code, port;
  if (Split(frame,f)!=8 || f[0]!=kPrefix || f[1]!="REPLY" ||
      !kytestore::SystemUtil::ParseUnsigned(f[2],code) || !kytestore::client::IsValidCode(code) ||
      !kytestore::SystemUtil::ParseUnsigned(f[3],r.heartbeat.session) ||
      !kytestore::SystemUtil::ParseUnsigned(f[4],r.heartbeat.retry_after_us) ||
      !kytestore::SystemUtil::ParseUnsigned(f[6],port) || port>UINT16_MAX)
    return {Code::kProtocolError,"invalid membership reply"};
  r.heartbeat.status = {static_cast<Code>(code),std::string(f[7])};
  r.endpoint = {std::string(f[5]),static_cast<uint16_t>(port)};
  out = std::move(r);
  return {};
}
}  // namespace kyte::root
