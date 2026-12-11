#include "protocol/topology/wire.h"

#include "protocol/frame_number.h"

namespace kyte::root::topology {
void Wire::Encode(const Request& r, Frame& f) {
  EncodeFields(
      f, "KPT1",
      {uint64_t(r.op), r.cluster, uint64_t(r.ns), r.group, uint64_t(r.shards), r.incarnation, r.member.sdk_id,
       uint64_t(r.member.ipv4), uint64_t(r.member.port), uint64_t(r.member.read_only), uint64_t(r.ttl_ms), r.sequence});
}
bool Wire::Decode(const Frame& f, Request& r) {
  Fields a;
  uint8_t op;
  if (Split(f, a) != 13 || a[0] != "KPT1" || !kyte::protocol::ParseFrameNumber(a[1], op) || op > uint8_t(Op::List) ||
      !kyte::protocol::ParseFrameNumber(a[2], r.cluster) || !kyte::protocol::ParseFrameNumber(a[3], r.ns) ||
      !kyte::protocol::ParseFrameNumber(a[5], r.shards) || !kyte::protocol::ParseFrameNumber(a[7], r.member.sdk_id) ||
      !kyte::protocol::ParseFrameNumber(a[8], r.member.ipv4) ||
      !kyte::protocol::ParseFrameNumber(a[9], r.member.port) ||
      !kyte::protocol::ParseFrameNumber(a[10], r.member.read_only) ||
      !kyte::protocol::ParseFrameNumber(a[11], r.ttl_ms) || !kyte::protocol::ParseFrameNumber(a[12], r.sequence))
    return false;
  r.op = Op(op);
  r.group = a[4];
  r.incarnation = a[6];
  return true;
}
void Wire::Encode(const Result& s, uint64_t cluster, const Reply& r, Frame& f) {
  EncodeFields(f, "KPR1",
               {uint64_t(s.code), uint64_t(s.cause), uint64_t(EncodeHint(s)), cluster, r.member.sdk_id,
                uint64_t(r.member.shard_id), uint64_t(r.remaining_ms), uint64_t(r.members.size())});
}
bool Wire::Decode(const Frame& f, uint64_t cluster, Result& s, Reply& r, size_t& count) {
  Fields a;
  uint32_t code, cause;
  uint64_t got;
  if (Split(f, a) != 9 || a[0] != "KPR1" || !kyte::protocol::ParseFrameNumber(a[1], code) ||
      !kyte::protocol::ParseFrameNumber(a[2], cause) || !kytestore::client::IsValidCode(code) ||
      !kytestore::client::IsValidCode(cause) || !kyte::protocol::ParseFrameNumber(a[4], got) ||
      !kyte::protocol::ParseFrameNumber(a[5], r.member.sdk_id) ||
      !kyte::protocol::ParseFrameNumber(a[6], r.member.shard_id) ||
      !kyte::protocol::ParseFrameNumber(a[7], r.remaining_ms) || !kyte::protocol::ParseFrameNumber(a[8], count) ||
      count > kMaxMembers)
    return false;
  s.code = Code(code);
  s.cause = Code(cause);
  return (cluster == got || s.code == Code::kClusterMismatch) && DecodeHint(a[3], s);
}
void Wire::EncodeMember(const Member& m, Frame& f) {
  EncodeFields(f, "KPM1", {m.sdk_id, uint64_t(m.ipv4), uint64_t(m.port), uint64_t(m.shard_id), uint64_t(m.read_only)});
}
bool Wire::DecodeMember(const Frame& f, Member& m) {
  Fields a;
  return Split(f, a) == 6 && a[0] == "KPM1" && kyte::protocol::ParseFrameNumber(a[1], m.sdk_id) && m.sdk_id &&
         kyte::protocol::ParseFrameNumber(a[2], m.ipv4) && m.ipv4 && kyte::protocol::ParseFrameNumber(a[3], m.port) &&
         m.port && kyte::protocol::ParseFrameNumber(a[4], m.shard_id) &&
         kyte::protocol::ParseFrameNumber(a[5], m.read_only) && m.read_only <= 1;
}
}  // namespace kyte::root::topology
