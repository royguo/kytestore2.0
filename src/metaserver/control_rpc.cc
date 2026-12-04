#include "blob_rpc.h"
#include "kyte/metaserver.h"
#include "kyte/protocol/control_socket.h"
#include "kyte/protocol/meta_catalog.h"
#include "kyte/protocol/meta_heartbeat.h"
#include "kytestore/fault_injection.h"
#include "kytestore/system_util.h"

namespace kyte::v2 {
void MetaServer::Handle(int fd) {
  protocol::ControlFrame::Frame frame{};
  local::IoDeadline deadline(root::LeasePolicy::kRpcTimeoutUs);
  if (!protocol::ControlSocket::Transfer(fd, frame, false, deadline)) return;
  auto* service = ready_.load();
  const uint64_t scope = service ? namespace_id_ : 0;
  if (protocol::MetaIoWire::Matches(frame)) {
    meta::BlobRpc::Serve(fd, frame, service, scope, deadline, rpc_metrics_);
    return;
  }
  if (protocol::MetaCatalogWire::Matches(frame)) {
    using Wire = protocol::MetaCatalogWire;
    Wire::Request req;
    Wire::Reply reply{scope};
    Wire::NameBuffer name;
    const auto body = Wire::NameBody(frame, name);
    if (!protocol::ControlSocket::Transfer(fd, body, false, deadline)) return;
    reply.status = Wire::Decode(frame, body, req);
    if (reply.status.ok()) {
      const uint64_t started = kytestore::SystemUtil::MonotonicMicros();
      if (!service) {
        reply.status = {root::Code::kUnavailable, "MetaServer is waiting for discovery or storage"};
        reply.status.control_hint.scope = control::FailureScope::Endpoint;
      } else if (scope != req.namespace_id)
        reply.status = {root::Code::kNamespaceMismatch, "wrong metadata namespace"};
      else {
        meta::Call call{scope, std::min(deadline.Remaining(), req.timeout_us), 0, &reply.status.control_hint};
        auto status = req.op == Wire::Op::Create
                          ? service->CreateBlob({call, {req.operation_high, req.operation_low}}, req.blob, reply.id)
                          : service->LookupBlobId(call, req.blob.blob_name, reply.id);
        reply.status.code = static_cast<root::Code>(status.code);
        reply.status.cause = static_cast<root::Code>(status.cause_code);
      }
      rpc_metrics_.Record(req.op, static_cast<kytestore_status_t>(reply.status.code),
                          static_cast<kytestore_status_t>(reply.status.cause),
                          kytestore::SystemUtil::MonotonicMicros() - started);
    }
#ifdef KYTE_ENABLE_FAULT_INJECTION
    root::Code injected;
    if (reply.status.ok() && req.op == Wire::Op::Create &&
        kytestore::fault::Inject("ms.catalog.drop_create_reply", injected))
      return;
#endif
    Wire::Encode(reply, frame);
  } else {
    protocol::MetaHeartbeat beat;
    auto status = protocol::MetaHeartbeatWire::Decode(frame, beat);
    if (status.ok()) {
      if (!service) {
        status.code = root::Code::kUnavailable;
        status.control_hint.scope = control::FailureScope::Endpoint;
      } else if (scope != beat.namespace_id)
        status.code = root::Code::kNamespaceMismatch;
      else {
        auto accepted = service->Heartbeat({scope, deadline.Remaining(), 0, &status.control_hint},
                                           {{beat.node_id, beat.disk_id}, beat.session});
        status.code = static_cast<root::Code>(accepted.code);
        status.cause = static_cast<root::Code>(accepted.cause_code);
      }
    }
    protocol::MetaHeartbeatWire::Reply(scope, beat.session, status, frame);
  }
  protocol::ControlSocket::Transfer(fd, frame, true, deadline);
}
}  // namespace kyte::v2
