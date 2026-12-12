#include "bucket/encoding.h"
#include "shard/shard.h"
#include "shard/wire.h"

namespace kytestore::kitecache {
static constexpr std::string_view kPeerUsage = "KCU1";  // Big-endian bucket ID, reply is three uint64 byte counts.

Status Shard::BucketOwner(uint32_t bucket, uint64_t& sdk_id) const {
  if (bucket >= options_.bucket_count) return {KYTESTORE_OUT_OF_RANGE};
  uint16_t route;
  {
    std::shared_lock lock(gate_);
    route = routes_.Route(bucket, options_.shard_count);
  }
  return ResolveWriter(route, sdk_id);
}

Status Shard::ResolveWriter(uint16_t route, uint64_t& sdk_id) const {
  auto s = peer_.CachedWriter(route, sdk_id);
  // A vacant writer is a routing failure. Only the owner's KV reply may report a missing key.
  return s.code == KYTESTORE_NOT_FOUND ? Status{KYTESTORE_UNAVAILABLE} : s;
}

Status Shard::LocalUsage(uint32_t bucket, BucketUsage& result) const {
  if (bucket >= options_.bucket_count) return {KYTESTORE_OUT_OF_RANGE};
  std::shared_lock lock(gate_);
  auto it = buckets_.find(bucket);
  if (stopping_ || !active_ || it == buckets_.end()) return {KYTESTORE_BUSY};
  return it->second->Usage(result);
}

Status Shard::Usage(uint32_t bucket, BucketUsage& result) const try {
  auto s = LocalUsage(bucket, result);
  if (s.code != KYTESTORE_BUSY) return s;
  // Consult the local routing snapshot only. A peer never forwards again on a stale route.
  uint64_t owner = 0;
  s = BucketOwner(bucket, owner);
  if (!s.ok()) return s;
  if (owner == self_.sdk_id) return {KYTESTORE_BUSY};
  std::string request(kPeerUsage), reply;
  encoding::Append(request, bucket, 4);
  s = peer_.Call(owner, request, reply);
  if (s.code == KYTESTORE_OUTCOME_UNKNOWN) return {KYTESTORE_UNAVAILABLE, "peer usage interrupted", s.cause_code};
  if (!s.ok()) return s;
  if (reply.size() != 24) return {KYTESTORE_PROTOCOL_ERROR};
  std::string_view bytes(reply);
  result = {encoding::Read(bytes.substr(0, 8)), encoding::Read(bytes.substr(8, 8)), encoding::Read(bytes.substr(16))};
  return {};
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

Status Shard::Handle(uint64_t source, std::string_view request, std::string& result) {
  if (request.starts_with(kPeerUsage)) {
    request.remove_prefix(kPeerUsage.size());
    if (request.size() != 4) return {KYTESTORE_PROTOCOL_ERROR};
    BucketUsage usage;
    auto s = LocalUsage(static_cast<uint32_t>(encoding::Read(request)), usage);
    if (!s.ok()) return s;
    result.clear();
    encoding::Append(result, usage.user_written_bytes, 8);
    encoding::Append(result, usage.logical_bytes, 8);
    encoding::Append(result, usage.physical_bytes, 8);
    return {};
  }
  Forwarded call{};
  auto s = Forwarded::Decode(options_, request, call);
  if (!s.ok()) return s;

  // This is a terminal handler. Never send an incoming request back into routing, even during a swap.
  std::shared_lock lock(gate_);
  if (stopping_ || !active_) return Forwarded::Moved();
  auto it = buckets_.find(call.bucket);
  if (it == buckets_.end() || routes_.Revision() != call.revision) {
    if (call.revision > routes_.Revision() || it == buckets_.end()) stale_ = true;
    return Forwarded::Moved();
  }
  if (!call.request.ReadOnly()) {
    // The peer transport checks membership. Only the elected sender of a writable shard may mutate.
    uint64_t writer = 0;
    s = ResolveWriter(call.source_shard, writer);
    if (!s.ok()) return s;
    if (writer != source || writer == self_.sdk_id) return {KYTESTORE_CONFLICT};
  }
  s = Execute(*it->second, call.request, result);
  // Reserve the route rejection signal strictly for the checks above, even if a backend uses the same codes.
  if (Forwarded::IsMoved(s)) s.cause_code = KYTESTORE_OK;
  return s;
}

// Both entry points hold the same shared gate from lookup through the final lease check. A queued
// pressure Put pins the bucket and its input bytes until the local eviction worker has completed it.
Status Shard::Execute(Bucket& bucket, const Request& request, std::string& result) {
  const auto& [op, key, value, ttl] = request;
  std::string output;
  auto s = bucket.Apply(op, key, value, ttl, output);
  if (op == Operation::Put && s.code == KYTESTORE_BUSY) s = eviction_.Admit(bucket, key, value, ttl);
  if (!ownership_.Live()) {
    Wake();
    // A pause can invalidate either a hit or a miss. Preserve a storage error that revoked the grant.
    if (s.ok() || s.code == KYTESTORE_NOT_FOUND) return {KYTESTORE_CONFLICT};
  }
  if (s.ok() && request.ReadOnly()) result.swap(output);
  return s;
}

Status Shard::Apply(const Request& request, std::string& result) try {
  if (options_.peer.read_only && !request.ReadOnly()) return {KYTESTORE_UNSUPPORTED};
  const auto id = KiteCache::BucketForKey(request.key, options_.bucket_count);
  uint64_t previous_owner = 0, previous_revision = 0;
  for (;;) {
    std::shared_lock lock(gate_);
    if (stopping_) return {KYTESTORE_UNAVAILABLE};
    if (!options_.peer.read_only) {
      if (!active_) return {KYTESTORE_BUSY};
      auto local = buckets_.find(id);
      if (local != buckets_.end()) return Execute(*local->second, request, result);
      if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
    }

    const auto revision = routes_.Revision();
    const auto route = routes_.Route(id, options_.shard_count);
    lock.unlock();  // An outbound call must never delay retirement or block an incoming peer.
    uint64_t owner = 0;
    auto s = ResolveWriter(route, owner);
    if (!s.ok()) return s;
    if (owner == self_.sdk_id || (owner == previous_owner && revision == previous_revision)) return {KYTESTORE_BUSY};

    std::string bytes, reply;
    s = Forwarded{self_.shard_id, id, revision, request}.Encode(options_, bytes);
    if (!s.ok()) return s;
    s = peer_.Call(owner, bytes, reply);
    if (!Forwarded::IsMoved(s)) return Forwarded::Complete(request, std::move(s), reply, result);

    // Only an explicit refusal before execution permits one more lookup. A different route must
    // already be visible locally. Topology refresh and lease acquisition stay off the request path.
    stale_ = true;
    if (previous_owner) return s;
    previous_owner = owner;
    previous_revision = revision;
  }
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}
}  // namespace kytestore::kitecache
