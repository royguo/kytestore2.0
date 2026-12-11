#pragma once
#include <cassert>

#include "rootserver/store.h"
namespace kytestore::tests {
inline void PluginTopologyContract(kyte::root::RootStore& first, kyte::root::RootStore& second) {
  using namespace kyte::root::topology;
  Request r{};
  r.cluster = first.cluster_id();
  r.ns = 6;
  r.group = "backend-test";
  r.shards = UINT16_MAX;
  r.op = Op::Join;
  r.incarnation = std::string(32, 'a');
  r.member = {0, 0x7f000001, 12400, 0, 0};
  r.ttl_ms = 60000;
  Reply reply;
  assert(first.PluginTopology(r, reply).ok() && reply.member.sdk_id == 1 && !reply.member.shard_id);
  assert(second.PluginTopology(r, reply).ok() && reply.member.sdk_id == 1);
  auto other = r;
  other.incarnation.assign(32, 'b');
  other.member.port++;
  assert(second.PluginTopology(other, reply).ok() && reply.member.sdk_id == 2 && reply.member.shard_id == 1);
  other.op = Op::List;
  assert(first.PluginTopology(other, reply).ok() && reply.members.size() == 2);
  r.member.sdk_id = 1;
  r.op = Op::Renew;
  r.sequence = 1;
  assert(second.PluginTopology(r, reply).ok() && first.PluginTopology(r, reply).ok());
  r.op = Op::Leave;
  assert(first.PluginTopology(r, reply).ok() && second.PluginTopology(r, reply).ok());
  assert(first.PluginTopology(other, reply).ok() && reply.members.size() == 1 && reply.members[0].sdk_id == 2);
  other.cluster ^= 1;
  assert(second.PluginTopology(other, reply).code == Code::kClusterMismatch);
}
}  // namespace kytestore::tests
