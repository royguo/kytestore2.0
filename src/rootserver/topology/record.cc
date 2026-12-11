#include "rootserver/topology/record.h"

#include <cstring>

#include "common/system_util.h"
#include "protocol/frame_number.h"

namespace kyte::root::topology {
std::string RecordCodec::Store(const Record& r) {
  Frame f;
  auto size =
      EncodeFields(f, "KTM1",
                   {r.member.sdk_id, uint64_t(r.member.ipv4), uint64_t(r.member.port), uint64_t(r.member.shard_id),
                    uint64_t(r.member.read_only), r.incarnation, uint64_t(r.ttl_ms), r.expires_us, r.sequence});
  return {f.data(), size};
}
bool RecordCodec::Load(std::string_view bytes, Record& r) {
  Frame f{};
  Fields a;
  if (bytes.size() >= f.size()) return false;
  std::memcpy(f.data(), bytes.data(), bytes.size());
  if (Split(f, a) != 10 || a[0] != "KTM1" || !kyte::protocol::ParseFrameNumber(a[1], r.member.sdk_id) ||
      !r.member.sdk_id || !kyte::protocol::ParseFrameNumber(a[2], r.member.ipv4) || !r.member.ipv4 ||
      !kyte::protocol::ParseFrameNumber(a[3], r.member.port) || !r.member.port ||
      !kyte::protocol::ParseFrameNumber(a[4], r.member.shard_id) ||
      !kyte::protocol::ParseFrameNumber(a[5], r.member.read_only) || r.member.read_only > 1 ||
      !kyte::protocol::ParseFrameNumber(a[7], r.ttl_ms) || !r.ttl_ms ||
      !kyte::protocol::ParseFrameNumber(a[8], r.expires_us) || !kyte::protocol::ParseFrameNumber(a[9], r.sequence))
    return false;
  uint64_t high = 0, low = 0;
  if (r.ttl_ms > kMaxLeaseMs || !r.expires_us || !kytestore::SystemUtil::ParseStorageId(a[6], high, low) ||
      !(high || low))
    return false;
  r.incarnation = a[6];
  return true;
}
}  // namespace kyte::root::topology
