#include "kyte/chunkserver_membership.h"
#include "kyte/protocol/meta_heartbeat.h"
#include "kyte/protocol/meta_io.h"
#include "photon_control_stream.h"

namespace kyte::v2::local {
Result NetworkMetaServerClient::ReportSeals(uint64_t scope, const kytestore::ChunkServerTarget& target,
                                            uint64_t session, std::span<const kytestore::protocol::DiskSeal> batch) {
  using Wire = protocol::MetaIoWire;
  if (!session || batch.empty() || batch.size() > kytestore::protocol::kDiskSealReport)
    return {Code::kInvalidArgument, "invalid disk Seal report"};
  auto budget = peers_.Budget(MembershipOptions::kRpcTimeoutUs);
  root::ServiceDirectory view;
  auto result = roots_.Discover(view, budget);
  if (!result.ok()) return result;
  if (view.namespace_id != scope) return {Code::kNamespaceMismatch, "Seal report belongs to another namespace"};
  peers_.ReplaceEndpoints(view.metaservers);
  meta::RowWriter body;
  body(target, session, uint32_t(batch.size()));
  for (const auto& seal : batch) body(seal);
  return peers_.Call(
      budget, control::Replay::IdempotentMutation,
      [&](const ChunkServerEndpoint& peer, const IoDeadline& deadline) -> control::AttemptResult {
        protocol::PhotonControlStream conn(deadline);
        Wire::Header h{Wire::Op::DiskSeals, scope, deadline.Remaining(), {session, batch.front().task}}, reply;
        protocol::ControlFrame::Frame frame;
        Wire::Encode(h, body.data, frame);
        if (!conn.Connect(peer))
          return control::AttemptResult::Transport({Code::kUnavailable, "MS connection failed"}, false);
        if (!conn.Send(frame) || !conn.Send(body.data) || !conn.Receive(frame) || !Wire::Decode(frame, reply) ||
            reply.scope != scope || reply.id != h.id || reply.op != h.op || reply.size > 8192)
          return control::AttemptResult::Transport({Code::kUnavailable, "incomplete disk Seal report"}, true);
        std::string response(reply.size, 0);
        if (!conn.Receive(response) || Crc32c(response) != reply.crc)
          return control::AttemptResult::Transport({Code::kProtocolError, "invalid disk Seal report response"}, true);
        try {
          meta::RowReader reader(response);
          meta::Status status;
          uint32_t hint;
          reader(status, hint);
          Result out{static_cast<Code>(status.code), std::move(status.message)};
          if (!reader.bytes.empty() || !control::ReplyHint::Decode(hint, out.control_hint))
            meta::RecordFormat::Invalid();
          return {std::move(out)};
        } catch (const meta::StoreFailure&) {
          return control::AttemptResult::Transport({Code::kProtocolError, "malformed disk Seal report status"}, true);
        }
      });
}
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
