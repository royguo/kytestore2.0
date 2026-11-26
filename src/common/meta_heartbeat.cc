#include "kyte/protocol/meta_heartbeat.h"

#include "kytestore/system_util.h"

namespace kyte::protocol {
using kytestore::SystemUtil;
using root::Code;
root::Result MetaHeartbeatWire::Encode(const MetaHeartbeat& r, Frame& frame) {
  if (!r.namespace_id || !r.session || !SystemUtil::ValidStorageId(r.node_id) || !SystemUtil::ValidStorageId(r.disk_id))
    return {Code::kInvalidArgument, "invalid MetaServer heartbeat"};
  Finish(std::string(kPrefix) + "\tHEARTBEAT\t" + r.node_id + '\t' + r.disk_id + '\t' + std::to_string(r.session) +
             '\t' + std::to_string(r.namespace_id),
         frame);
  return {};
}
root::Result MetaHeartbeatWire::Decode(const Frame& frame, MetaHeartbeat& out) {
  Fields f{};
  uint64_t session, ns;
  if (Split(frame, f) != 6 || f[0] != kPrefix || f[1] != "HEARTBEAT" || !SystemUtil::ValidStorageId(f[2]) ||
      !SystemUtil::ValidStorageId(f[3]) || !SystemUtil::ParseUnsigned(f[4], session) || !session ||
      !SystemUtil::ParseUnsigned(f[5], ns) || !ns)
    return {Code::kProtocolError, "invalid MetaServer heartbeat frame"};
  out = {std::string(f[2]), std::string(f[3]), session, ns};
  return {};
}
void MetaHeartbeatWire::Reply(uint64_t ns, uint64_t session, const root::Result& status, Frame& frame) {
  Finish(std::string(kPrefix) + "\tACK\t" + std::to_string(session) + '\t' +
             std::to_string(static_cast<unsigned>(status.code)) + '\t' + std::to_string(ns) + '\t' +
             std::to_string(EncodeHint(status)) + '\t' + std::to_string(static_cast<unsigned>(status.cause)),
         frame);
}
root::Result MetaHeartbeatWire::CheckReply(uint64_t ns, uint64_t session, const Frame& frame, bool* verified) {
  if (verified) *verified = false;
  Fields f{};
  uint64_t confirmed, code, scope, cause;
  if (Split(frame, f) != 7 || f[0] != kPrefix || f[1] != "ACK" || !SystemUtil::ParseUnsigned(f[2], confirmed) ||
      confirmed != session || !SystemUtil::ParseUnsigned(f[3], code) || !kytestore::client::IsValidCode(code) ||
      !SystemUtil::ParseUnsigned(f[4], scope) || !SystemUtil::ParseUnsigned(f[6], cause) ||
      !kytestore::client::IsValidCode(cause))
    return {Code::kProtocolError, "invalid MetaServer heartbeat acknowledgement"};
  root::Result result{static_cast<Code>(code), code ? "MetaServer rejected heartbeat" : ""};
  result.cause = static_cast<Code>(cause);
  if (!DecodeHint(f[5], result)) return {Code::kProtocolError, "invalid heartbeat reply evidence"};
  if (scope != ns && result.code != Code::kNamespaceMismatch && (scope || result.code != Code::kUnavailable))
    return {Code::kNamespaceMismatch, "foreign MetaServer heartbeat reply"};
  if (verified) *verified = true;
  return result;
}
}  // namespace kyte::protocol
