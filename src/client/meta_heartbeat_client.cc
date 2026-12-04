#include "kyte/chunkserver_membership.h"
#include "kyte/protocol/meta_heartbeat.h"
#include "photon_control_stream.h"

namespace kyte::v2::local {
Result NetworkMetaServerClient::Heartbeat(std::string_view node, std::string_view disk, uint64_t session) {
  protocol::MetaHeartbeatWire::Frame request{}, reply{};
  auto budget = peers_.Budget(MembershipOptions::kRpcTimeoutUs);
  root::ServiceDirectory view;
  auto result = roots_.Discover(view, budget);
  if (!result.ok()) return result;
  result =
      protocol::MetaHeartbeatWire::Encode({std::string(node), std::string(disk), session, view.namespace_id}, request);
  if (!result.ok()) return result;
  peers_.ReplaceEndpoints(view.metaservers);
  return peers_.Call(
      budget, control::Replay::IdempotentMutation,
      [&](const ChunkServerEndpoint& peer, const IoDeadline& deadline) -> control::AttemptResult {
        protocol::PhotonControlStream conn(deadline);
        if (!conn.Connect(peer))
          return control::AttemptResult::Transport({Code::kUnavailable, "MS connection failed"}, false);
        if (!conn.Send(request) || !conn.Receive(reply))
          return control::AttemptResult::Transport({Code::kUnavailable, "incomplete MS heartbeat exchange"}, true);
        bool verified;
        auto status = protocol::MetaHeartbeatWire::CheckReply(view.namespace_id, session, reply, &verified);
        if (!verified) return control::AttemptResult::Transport(std::move(status), true);
        return {std::move(status)};
      });
}
}  // namespace kyte::v2::local
