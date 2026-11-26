#pragma once
#include "kyte/protocol/control_frame.h"
#include "kyte/root/membership.h"

namespace kyte::protocol {
// An MS acknowledges receipt of the CS observation; the RS owns the lease.
struct MetaHeartbeat {
  std::string node_id, disk_id;
  uint64_t session = 0, namespace_id = 0;
};
class MetaHeartbeatWire : public ControlFrame {
 public:
  static root::Result Encode(const MetaHeartbeat&, Frame&);
  static root::Result Decode(const Frame&, MetaHeartbeat&);
  static void Reply(uint64_t namespace_id, uint64_t session, const root::Result&, Frame&);
  static root::Result CheckReply(uint64_t namespace_id, uint64_t session, const Frame&, bool* verified = nullptr);

 private:
  static constexpr std::string_view kPrefix = "KMS3";
};
}  // namespace kyte::protocol
