#include "client/root_client.h"
#include "protocol/control_socket.h"
#include "protocol/native_control.h"
#include "rootserver/topology/wire.h"

namespace kyte::root {
Result RootServerClient::PluginTopology(topology::Request& r, topology::Reply& out, uint64_t timeout) const {
  if (!configuration_.ok()) return configuration_;
  auto budget = peers_.Budget(timeout);
  if (!cluster_id()) {
    ServiceDirectory view;
    if (auto s = Discover(view, budget); !s.ok()) return s;
  }
  r.cluster = cluster_id();
  if (auto s = topology::Directory::Validate(r); !s.ok()) return s;
  topology::Wire::Frame request;
  topology::Wire::Encode(r, request);
  return peers_.Call(
      budget, r.op == topology::Op::List ? control::Replay::ReadOnly : control::Replay::IdempotentMutation,
      [&](const ChunkServerEndpoint& ep, const control::Deadline& limit) -> control::AttemptResult {
        bool submitted = false;
        Result business;
        topology::Reply reply;
        const auto sent = protocol::NativeControl::Send(ep, request, limit, submitted, [&](int fd) -> Result {
          topology::Wire::Frame frame;
          size_t count = 0;
          if (!protocol::ControlSocket::Transfer(fd, frame, false, limit)) return {Code::kUnavailable};
          if (!topology::Wire::Decode(frame, r.cluster, business, reply, count) ||
              (count && (r.op != topology::Op::List || !business.ok())))
            return {Code::kProtocolError};
          reply.members.reserve(count);
          for (size_t i = 0; i < count; ++i) {
            topology::Member member{};
            if (!protocol::ControlSocket::Transfer(fd, frame, false, limit)) return {Code::kUnavailable};
            if (!topology::Wire::DecodeMember(frame, member) || member.shard_id >= r.shards ||
                (i && member.sdk_id <= reply.members.back().sdk_id))
              return {Code::kProtocolError};
            reply.members.push_back(member);
          }
          if (business.ok() && (r.op == topology::Op::Join || r.op == topology::Op::Renew) &&
              (!reply.member.sdk_id || reply.member.shard_id >= r.shards ||
               (r.op == topology::Op::Renew && reply.member.sdk_id != r.member.sdk_id)))
            return {Code::kProtocolError};
          return {};
        });
        if (!sent.ok()) return control::AttemptResult::Transport(sent, submitted);
        if (business.ok()) out = std::move(reply);
        return {std::move(business)};
      });
}
}  // namespace kyte::root
