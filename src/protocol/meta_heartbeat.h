#pragma once
#include "protocol/control_frame.h"
#include "rootserver/membership.h"

namespace kyte::protocol {
// An MS acknowledges receipt of the CS observation; the RS owns the lease.
struct MetaHeartbeat {
  std::string node_id;      // Stable identity of the reporting node.
  std::string disk_id;      // Stable identity of its disk.
  uint64_t session = 0;     // Current RS registration session.
  uint64_t cluster_id = 0;  // Cluster discovered through RS.
};
class MetaHeartbeatWire : public ControlFrame {
 public:
  static root::Result Encode(const MetaHeartbeat&, Frame&);
  static root::Result Decode(const Frame&, MetaHeartbeat&);
  static void Reply(uint64_t cluster_id, uint64_t session, const root::Result&, Frame&);
  static root::Result CheckReply(uint64_t cluster_id, uint64_t session, const Frame&, bool* verified = nullptr);

 private:
  static constexpr std::string_view kPrefix = "KMS4";
};
}  // namespace kyte::protocol
