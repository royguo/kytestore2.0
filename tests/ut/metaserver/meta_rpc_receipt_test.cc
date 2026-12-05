#include <sys/socket.h>

#include <cassert>

#include "chunkserver/io_util.h"
#include "metaserver/blob_rpc.h"
#include "metaserver/foreground_rpc_metrics.h"
#include "ut/common/metaserver_fixture.h"

namespace kytestore::tests::meta_rpc_receipt {
using namespace meta_fixture;
using Wire = kyte::protocol::MetaIoWire;
using Socket = kyte::protocol::ControlSocket;
using kyte::v2::local::IoDeadline;

struct Reply {
  kyte::meta::Status status;  // Decoded domain result.
  std::string body;           // Remaining result bytes, empty on rejection.
};
static Reply Dispatch(Service* service, ForegroundRpcMetrics& metrics, Wire::Op op, OperationId id, std::string body,
                      uint64_t scope = 7) {
  int pair[2];
  assert(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, pair) == 0);
  kyte::v2::local::IoUtil::Fd server(pair[0]), caller(pair[1]);
  IoDeadline deadline(1'000'000);
  kyte::protocol::ControlFrame::Frame frame;
  Wire::Encode({op, scope, 1'000'000, id}, body, frame);
  assert(Socket::Transfer(caller.value, body, true, deadline));
  BlobRpc::Serve(server.value, frame, service, 7, deadline, metrics);
  Wire::Header header;
  assert(Socket::Transfer(caller.value, frame, false, deadline) && Wire::Decode(frame, header));
  assert(header.id == id && header.scope == scope && header.op == op);
  std::string response;
  assert(Wire::Receive(caller.value, header, response, deadline));
  Reply reply;
  RowReader read(response);
  uint32_t hint = 0;
  read(reply.status, hint);
  reply.body = read.bytes;
  if (!reply.status.ok()) assert(reply.body.empty());
  return reply;
}
template <class... Args>
static std::string Body(const Args&... args) {
  RowWriter out;
  out(args...);
  return std::move(out.data);
}
static SessionLease Lease(const Reply& reply) {
  assert(reply.status.ok());
  RowReader in(reply.body);
  SessionLease lease;
  in(lease);
  assert(in.bytes.empty() && lease.namespace_id == 7 && lease.session_id);
  return lease;
}

int Entry(int, char**) {
  Fixture f;
  ForegroundRpcMetrics metrics;
  BlobId blob{};
  assert(f.a->CreateBlob(f.Mut(), {1000, ReplicaType::Replica, "lease-owner", {}, 1}, blob).ok());
  const auto id = f.Mut().operation_id;
  const auto start = Body(std::string("writer"));
  const auto open = Wire::Op::Session;
  assert(Dispatch(nullptr, metrics, open, id, start).status.code == KYTESTORE_UNAVAILABLE);
  assert(Dispatch(f.a.get(), metrics, open, id, start, 8).status.code == KYTESTORE_NAMESPACE_MISMATCH);
  assert(Dispatch(f.a.get(), metrics, open, id, start + "!").status.code == KYTESTORE_CORRUPTION);
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(Dispatch(f.a.get(), metrics, open, id, start).status.code == KYTESTORE_OUTCOME_UNKNOWN);
  f.Restart();
  auto session = Lease(Dispatch(f.b.get(), metrics, open, id, start));
  assert(Dispatch(f.a.get(), metrics, open, id, Body(std::string("another-writer"))).status.code == KYTESTORE_CONFLICT);
  assert(Lease(Dispatch(f.a.get(), metrics, open, id, start)).session_id == session.session_id);
  const auto renewal = [&](Service* service, uint64_t seq) {
    return Dispatch(service, metrics, Wire::Op::Renew, {}, Body(blob, session.session_id, seq));
  };
  const auto fresh = Lease(renewal(f.a.get(), 5));
  f.store.now += 20;
  assert(renewal(f.b.get(), 4).status.code == KYTESTORE_CONFLICT);
  const auto same = Lease(renewal(f.b.get(), 5));
  assert(same.session_id == fresh.session_id && same.accepted_renew_sn == 5);
  assert(same.remaining_lease_us + 20 == fresh.remaining_lease_us);
  const auto closed = f.Mut().operation_id;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  auto close = [&](Service* service) {
    return Dispatch(service, metrics, Wire::Op::EndSession, closed, Body(session.session_id));
  };
  assert(close(f.a.get()).status.code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(close(f.b.get()).status.ok());
  assert(renewal(f.a.get(), 6).status.code == KYTESTORE_NOT_FOUND);
  const auto totals = metrics.Totals();
  assert(totals.requests == 13 && totals.failures == 8);
  return 0;
}
}  // namespace kytestore::tests::meta_rpc_receipt
