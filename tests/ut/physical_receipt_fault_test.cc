#include <atomic>
#include <cassert>

#include "client/root_call.h"
#include "metaserver/chunk_control.h"
#include "protocol/chunk_rpc.h"
#include "protocol/control_listener.h"
#include "protocol/control_socket.h"

namespace kytestore::tests::physical_receipt_fault {
using namespace kyte::meta;
using kyte::protocol::ControlSocket;
using kyte::v2::local::IoDeadline;
static const ChunkServerTarget target{std::string(32, 'b'), std::string(32, 'a')};

static kyte::root::Result Resolve(const ChunkServerEndpoint& endpoint, kyte::root::RootCall& call) {
  call.submitted = true;
  call.reply.namespace_id = 7;
  if (call.request.op == kyte::root::RootWire::Request::Discover) return {};
  assert(call.request.op == kyte::root::RootWire::Request::Resolve);
  if (call.request.report.disk_ids.front() != target.disk_id) {
    call.reply.heartbeat.status = {client::Code::kNotFound, "disk absent from directory"};
  } else {
    call.reply.endpoint = endpoint;
    call.reply.heartbeat.session = 8;
  }
  return {};
}

class Disk {
 public:
  Disk() {
    assert(listener_.Start("127.0.0.1", 0, 2, [this](int fd, unsigned) { Serve(fd); }).ok());
  }
  ChunkServerEndpoint Address() const { return {"127.0.0.1", listener_.port()}; }
  std::atomic<unsigned> lookups{0}, deletes{0};

 private:
  void Serve(int fd) {
    using C = wire::FrameCodec;
    using S = wire::HeaderSlot;
    IoDeadline deadline(5'000'000);
    for (;;) {
      wire::Header h;
      if (!ControlSocket::Transfer(fd, {reinterpret_cast<char*>(h.data()), h.size()}, false, deadline)) return;
      auto reply = C::ResponseHeader(h);
      const auto op = C::GetOperation(C::Decode(h, S::OperationOrStatus));
      const auto id = C::Decode(h, S::ChunkId);
      std::string body;
      if (op == wire::Operation::BindTarget) {
        body.resize(C::Decode(h, S::Length));
        assert(ControlSocket::Transfer(fd, body, false, deadline));
        assert(body.empty() || body == C::EncodeTarget(target));
        body = C::EncodeTarget(target);
      } else if (op == wire::Operation::Info) {
        ++lookups;
        if (id == 99) {
          C::Encode(reply, S::OperationOrStatus, KYTESTORE_NOT_FOUND);
        } else {
          client::ChunkInfo info;
          info.unique_id = 31;
          info.capacity = 4096;
          info.readable_end = info.length = 50;
          if (id == 2) info.recovery_flags = KYTESTORE_WRITE_RECOVERY_REQUIRED;
          auto fields = C::EncodeInfo(info);
          body.assign(reinterpret_cast<const char*>(fields.data()), fields.size());
        }
      } else {
        assert(op == wire::Operation::Delete && id == 1);
        wire::InstanceFields instance{};
        assert(
            ControlSocket::Transfer(fd, {reinterpret_cast<char*>(instance.data()), instance.size()}, false, deadline));
        assert(C::Decode(instance, wire::InstanceSlot::UniqueId) == 31);
        ++deletes;
      }
      C::Encode(reply, S::Length, body.size());
      C::Encode(reply, S::Crc, kyte::v2::local::ExtendCrc32c(C::HeaderCrc(reply), body));
      if (!ControlSocket::Transfer(fd, {reinterpret_cast<char*>(reply.data()), reply.size()}, true, deadline) ||
          !ControlSocket::Transfer(fd, body, true, deadline))
        return;
    }
  }
  kyte::protocol::ControlListener listener_;
};

int Entry(int, char**) {
  Disk peer;
  kyte::root::RootServerClient roots({peer.Address()}, Resolve);
  ChunkControl control(roots, "", 2);
  const Call call{7, 2'000'000};
  ReplicaWork work;
  work.target = {{21, 0, 9}, {0, target, 31, UnitRole::Replica, 0, 1}};
  work.ticket = {5, 2, 9};
  work.action = CheckChunkWork{6};
  WorkEvidence evidence;
  assert(control.ApplyWork(call, work, evidence).ok());
  const auto& observed = std::get<ChunkProbe>(evidence).observation;
  assert(observed && observed->creation_epoch == 6 && observed->placement_revision == 9);
  assert(observed->info.unique_id == 31 && observed->info.readable_end == 50);
  work.target.replica.target.disk_id.assign(32, 'f');
  const auto lookups = peer.lookups.load();
  assert(control.ApplyWork(call, work, evidence).ok() && !std::get<ChunkProbe>(evidence).observation);
  assert(peer.lookups == lookups);
  work.target.replica.target = target;
  work.target.replica.unit_chunk_id = 99;
  assert(control.ApplyWork(call, work, evidence).ok() && !std::get<ChunkProbe>(evidence).observation);
  work.action = InstallWork{};
  evidence = {};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_NOT_FOUND);
  assert(std::holds_alternative<InstallTargetUnavailable>(evidence));
  work.target.replica.unit_chunk_id = 1;
  evidence = {};
  assert(control.ApplyWork(call, work, evidence).code == KYTESTORE_CONFLICT);
  assert(std::holds_alternative<std::monostate>(evidence));

  // An inventory cursor can outlive a registration or the local object. Only matching evidence may issue Delete.
  const auto before = peer.lookups.load();
  InventoryUnit orphan{1, 31, 123};
  assert(control.RemoveInventoryUnit(call, {target, 7}, orphan).code == KYTESTORE_CONFLICT && peer.lookups == before);
  assert(control.RemoveInventoryUnit(call, {target, 8}, {1, 31, 0}).code == KYTESTORE_INVALID_ARGUMENT);
  assert(control.RemoveInventoryUnit(call, {target, 8}, {1, 30, 123}).ok() && !peer.deletes);
  assert(control.RemoveInventoryUnit(call, {target, 8}, {99, 31, 123}).ok() && !peer.deletes);
  assert(control.RemoveInventoryUnit(call, {target, 8}, orphan).ok() && peer.deletes == 1);

  // Recovery uses the observed size only for the exact writable incarnation and a stable local append.
  ChunkPlan plan;
  plan.capacity_bytes = plan.unit_capacity_bytes = 4096;
  plan.replicas = {work.target.replica};
  uint64_t bound = 125;
  assert(control.InspectTail(call, plan, bound).ok() && bound == 50);
  plan.replicas[0].unique_id = 30;
  assert(control.InspectTail(call, plan, bound).code == KYTESTORE_BUSY && !bound);
  plan.replicas[0].unique_id = 31;
  plan.replicas[0].unit_chunk_id = 2;
  assert(control.InspectTail(call, plan, bound).code == KYTESTORE_BUSY && !bound);
  plan.replicas.clear();
  assert(control.InspectTail(call, plan, bound).code == KYTESTORE_CORRUPTION && !bound);
  return 0;
}
}  // namespace kytestore::tests::physical_receipt_fault
