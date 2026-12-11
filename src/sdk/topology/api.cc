#include <cstring>

#include "common/system_util.h"
#include "rootserver/topology/directory.h"
#include "sdk/c_api/client_handle.h"
#include "sdk/core/blob_runtime.h"

namespace kytestore::blob::topology_api {
using namespace kyte::root::topology;
using Scope = kytestore_topology_scope_t;
using Ticket = kytestore_topology_ticket_t;
using Status = kytestore_blob_status_t;
constexpr Status invalid{KYTESTORE_INVALID_ARGUMENT, 0};

template <class Action>
Status WithScope(kytestore_blob_client_t* client, Scope scope, Op op, Action action) noexcept {
  if (!client) return {KYTESTORE_CLOSED, 0};
  if (!scope.shard_count || !scope.group.data || !scope.group.size || scope.group.size > 128) return invalid;
  try {
    Request req{};
    req.op = op;
    req.ns = kytestore::ResolveNamespaceId(scope.namespace_id);
    req.group.assign(scope.group.data, scope.group.size);
    req.shards = scope.shard_count;
    Reply reply;
    const auto send = [&] {
      auto& directory = client->runtime->directory;
      auto s = directory.Roots().PluginTopology(req, reply, directory.TimeoutUs());
      return Status{static_cast<kytestore_status_t>(s.code), static_cast<kytestore_status_t>(s.cause)};
    };
    return action(req, reply, send);
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, 0};
  } catch (...) {
    return {KYTESTORE_INTERNAL, 0};
  }
}
bool Identity(Request& r, const Ticket* t) {
  if (!t || strnlen(t->incarnation, sizeof(t->incarnation)) != 32) return false;
  r.incarnation.assign(t->incarnation, 32);
  return true;
}
}  // namespace kytestore::blob::topology_api
using namespace kytestore::blob::topology_api;

Status kytestore_blob_topology_join(kytestore_blob_client_t* client, Scope scope, uint32_t ip, uint16_t port,
                                    uint8_t read_only, uint32_t ttl, Ticket* t) {
  return WithScope(client, scope, Op::Join, [&](Request& r, Reply& out, auto send) {
    if (!t) return invalid;
    if (!t->incarnation[0]) {
      if (t->sdk_id || t->sequence) return invalid;
      std::string nonce;
      if (!kytestore::SystemUtil::RandomStorageId(nonce)) return Status{KYTESTORE_IO_ERROR, 0};
      std::memcpy(t->incarnation, nonce.c_str(), 33);
    }
    if (!Identity(r, t)) return invalid;
    r.member = {0, ip, port, 0, read_only};
    r.ttl_ms = ttl;
    auto s = send();
    if (!s.code) {
      t->sdk_id = out.member.sdk_id;
      t->shard_id = out.member.shard_id;
      t->remaining_ms = out.remaining_ms;
    }
    return s;
  });
}
Status kytestore_blob_topology_renew(kytestore_blob_client_t* client, Scope scope, Ticket* t) {
  return WithScope(client, scope, Op::Renew, [&](Request& r, Reply& out, auto send) {
    if (!Identity(r, t) || !t->sdk_id || t->sequence == UINT64_MAX) return invalid;
    r.member.sdk_id = t->sdk_id;
    r.sequence = t->sequence + 1;
    auto s = send();
    if (!s.code) {
      t->sequence = r.sequence;
      t->remaining_ms = out.remaining_ms;
    }
    return s;
  });
}
Status kytestore_blob_topology_leave(kytestore_blob_client_t* client, Scope scope, const Ticket* t) {
  return WithScope(client, scope, Op::Leave, [&](Request& r, Reply&, auto send) {
    if (!Identity(r, t) || !t->sdk_id) return invalid;
    r.member.sdk_id = t->sdk_id;
    return send();
  });
}
Status kytestore_blob_topology_list(kytestore_blob_client_t* client, Scope scope,
                                    kytestore_topology_snapshot_t* snapshot) {
  if (!snapshot || snapshot->members || snapshot->count) return invalid;
  return WithScope(client, scope, Op::List, [&](Request&, Reply& out, auto send) {
    auto s = send();
    if (s.code || out.members.empty()) return s;
    auto members = std::make_unique<Member[]>(out.members.size());
    std::copy(out.members.begin(), out.members.end(), members.get());
    *snapshot = {out.members.size(), members.release()};
    return s;
  });
}
void kytestore_blob_topology_snapshot_free(kytestore_topology_snapshot_t* s) {
  if (s) {
    delete[] s->members;
    *s = {};
  }
}
