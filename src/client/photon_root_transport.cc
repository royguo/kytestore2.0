#include "root_call.h"
#include "photon_control_stream.h"

namespace kyte::root {
Result PhotonRootTransport(const ChunkServerEndpoint& target, RootCall& call) {
  protocol::PhotonControlStream conn(call.deadline);
  if (!conn.Connect(target)) return {Code::kUnavailable, "RootServer connection failed"};
  call.submitted = true;
  if (!conn.Send(call.frame)) return {Code::kUnavailable, "RootServer send failed"};
  return call.Receive([&](auto& data) { return conn.Receive(data); });
}
}  // namespace kyte::root
