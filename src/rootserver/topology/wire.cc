#include "rootserver/topology/wire.h"

#include <charconv>
#include <cstring>

namespace kyte::root::topology {
template <class T>
static bool Number(std::string_view s, T& out) {
  auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
  return ec == std::errc{} && end == s.data() + s.size();
}
void Wire::Encode(const Request& r, Frame& f) {
  EncodeFields(
      f, "KPT1",
      {uint64_t(r.op), r.cluster, uint64_t(r.ns), r.group, uint64_t(r.shards), r.incarnation, r.member.sdk_id,
       uint64_t(r.member.ipv4), uint64_t(r.member.port), uint64_t(r.member.read_only), uint64_t(r.ttl_ms), r.sequence});
}
bool Wire::Decode(const Frame& f, Request& r) {
  Fields a;
  uint8_t op;
  if (Split(f, a) != 13 || a[0] != "KPT1" || !Number(a[1], op) || op > uint8_t(Op::List) || !Number(a[2], r.cluster) ||
      !Number(a[3], r.ns) || !Number(a[5], r.shards) || !Number(a[7], r.member.sdk_id) ||
      !Number(a[8], r.member.ipv4) || !Number(a[9], r.member.port) || !Number(a[10], r.member.read_only) ||
      !Number(a[11], r.ttl_ms) || !Number(a[12], r.sequence))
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
  if (Split(f, a) != 9 || a[0] != "KPR1" || !Number(a[1], code) || !Number(a[2], cause) ||
      !kytestore::client::IsValidCode(code) || !kytestore::client::IsValidCode(cause) || !Number(a[4], got) ||
      !Number(a[5], r.member.sdk_id) || !Number(a[6], r.member.shard_id) || !Number(a[7], r.remaining_ms) ||
      !Number(a[8], count) || count > Directory::kMaxMembers)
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
  return Split(f, a) == 6 && a[0] == "KPM1" && Number(a[1], m.sdk_id) && m.sdk_id && Number(a[2], m.ipv4) && m.ipv4 &&
         Number(a[3], m.port) && m.port && Number(a[4], m.shard_id) && Number(a[5], m.read_only) && m.read_only <= 1;
}
std::string Wire::Store(const Record& r) {
  Frame f;
  auto size =
      EncodeFields(f, "KTM1",
                   {r.member.sdk_id, uint64_t(r.member.ipv4), uint64_t(r.member.port), uint64_t(r.member.shard_id),
                    uint64_t(r.member.read_only), r.incarnation, uint64_t(r.ttl_ms), r.expires_us, r.sequence});
  return {f.data(), size};
}
bool Wire::Load(std::string_view bytes, Record& r) {
  Frame f{};
  Fields a;
  if (bytes.size() >= f.size()) return false;
  std::memcpy(f.data(), bytes.data(), bytes.size());
  if (Split(f, a) != 10 || a[0] != "KTM1" || !Number(a[1], r.member.sdk_id) || !r.member.sdk_id ||
      !Number(a[2], r.member.ipv4) || !r.member.ipv4 || !Number(a[3], r.member.port) || !r.member.port ||
      !Number(a[4], r.member.shard_id) || !Number(a[5], r.member.read_only) || r.member.read_only > 1 ||
      !Number(a[7], r.ttl_ms) || !r.ttl_ms || !Number(a[8], r.expires_us) || !Number(a[9], r.sequence))
    return false;
  r.incarnation = a[6];
  return true;
}
}  // namespace kyte::root::topology
