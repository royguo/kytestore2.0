#include "shard/shard.h"

#include <algorithm>
#include <chrono>
#include <cstdio>

#include "bucket/encoding.h"

namespace kytestore::cache {
static constexpr std::string_view kPeerGet = "KCG1";
static constexpr std::string_view kPeerExist = "KCE1";
static constexpr std::string_view kPeerUsage = "KCU1";  // Big-endian bucket ID, reply is three uint64 byte counts.

Shard::Shard(const Sdk& sdk, const PeerConnection& peer, const PluginTopology& topology, const Options& options,
             std::string identity)
    : sdk_(sdk),
      peer_(peer),
      topology_(topology),
      options_(options),
      identity_(std::move(identity)),
      assignments_(sdk, ResolveNamespaceId(options.namespace_id), "cache-buckets/" + identity_),
      ownership_(sdk, peer, options, identity_),
      eviction_(options.eviction) {}

Status Shard::Start(PeerInfo self) {
  self_ = self;
  if (!options_.peer.read_only)
    resources_ = std::make_unique<BucketResources>(options_.max_memory_bytes, options_.compaction_threads);
  auto s = Reconcile(true);
  if (!s.ok() && (options_.recovery_policy == RecoveryPolicy::kCleanStart || s.code != KYTESTORE_BUSY)) return s;
  if (!options_.peer.read_only || options_.shard_count > 1) worker_ = std::thread(&Shard::Maintain, this);
  return {};
}

void Shard::Wake() {
  std::lock_guard lock(wake_mutex_);
  signaled_ = true;
  wake_.notify_one();
}

void Shard::Stop() {
  if (stopping_.exchange(true)) return;
  Wake();
  if (worker_.joinable()) worker_.join();
  std::lock_guard lock(control_);
  Retire(true);
}

Status Shard::Snapshot(ShardSnapshot& result) const try {
  std::shared_lock lock(gate_);
  ShardSnapshot next{self_.sdk_id, self_.shard_id, routes_.Revision(), 0, {}};
  if (active_ && ownership_.Live()) {
    next.buckets = installed_;
    if (ownership_.Live())
      next.fence = ownership_.Grant().fence;
    else
      next.buckets.clear();
  }
  result = std::move(next);
  return {};
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

Status Shard::Move(uint64_t expected, std::string_view id, const std::vector<BucketMove>& changes, uint64_t& revision) {
  auto s = Plan::Move(options_, assignments_, expected, id, changes, revision);
  if (s.ok()) Wake();
  return s;
}

Status Shard::Observe(Target& next) const {
  if (options_.shard_count == 1) {
    if (options_.peer.read_only) return {};
    uint64_t owner = 0;
    auto s = peer_.CachedWriter(0, owner);
    if (s.code == KYTESTORE_NOT_FOUND) return {};
    if (!s.ok()) return s;
    next.elected = owner == self_.sdk_id;
    if (next.elected)
      for (uint32_t i = 0; i < options_.bucket_count; ++i) next.ids.push_back(i);
    return {};
  }
  auto s = next.plan.Load(options_, assignments_);
  if (!s.ok()) return s;
  std::vector<uint64_t> writers(options_.shard_count);
  if (options_.peer.read_only) {
    // A reader only needs routing hints. Reuse the peer snapshot without another RS round trip.
    s = peer_.CachedWriters(0, writers.data(), writers.size());
    if (!s.ok()) return s;
  } else {
    // A writer needs a fresh, single snapshot before admitting a new grant after recovery.
    TopologySnapshot members;
    s = topology_.List(members);
    if (!s.ok()) return s;
    for (size_t i = 0; i < writers.size(); ++i) {
      if (const auto* member = members.Writer(static_cast<uint16_t>(i))) writers[i] = member->sdk_id;
    }
    next.elected = writers[self_.shard_id] == self_.sdk_id;
  }
  next.plan.Place(writers);
  if (next.elected) next.ids = next.plan.Select(options_, self_.shard_id);
  return {};
}

Status Shard::Reconcile(bool initial) {
  if (active_ && !ownership_.Live()) Retire(false);
  // A single role has no alternative assignment. Renewal already checks its election.
  if (active_ && options_.shard_count == 1) return {};
  Target next;
  auto s = Observe(next);
  if (!s.ok()) {
    pending_valid_ = false;
    return s;
  }
  if (next.plan.Revision() < routes_.Revision()) return {KYTESTORE_CONFLICT};
  if (active_ && next.elected && installed_ != next.ids) {
    // Membership is normally stable. Ignore a single transient observation while MS still guards all
    // existing slots. A prospective writer cannot bind any of those slots during this grace period.
    if (!pending_valid_ || pending_ != next.ids) {
      pending_ = std::move(next.ids);
      pending_valid_ = true;
      return {};
    }
  }
  pending_valid_ = false;
  if (active_ && (!next.elected || installed_ != next.ids)) Retire(true);
  if (active_ || !next.elected) {
    std::unique_lock lock(gate_);
    routes_ = std::move(next.plan);
    if (initial && options_.recovery_policy == RecoveryPolicy::kCleanStart && !active_) return {KYTESTORE_BUSY};
    return {};
  }
  return Activate(next, initial && options_.recovery_policy == RecoveryPolicy::kCleanStart);
}

Status Shard::Activate(Target& next, bool clean) {
  auto s = ownership_.Acquire(self_, next.ids);
  if (!s.ok()) return s;
  struct Rollback {
    Ownership& lease;        // Releases even partially restored sets on every failure or exception.
    bool committed = false;  // True after the local serving snapshot is installed.
    ~Rollback() {
      if (!committed) lease.Release();
    }
  } rollback{ownership_};
  Buckets ready;
  std::vector<Bucket*> rotation;
  rotation.reserve(next.ids.size());
  for (auto id : next.ids) {
    if (!ownership_.Live() || stopping_) return {KYTESTORE_CONFLICT};
    auto b = std::make_unique<Bucket>(sdk_, options_, identity_, id, ownership_, *resources_);
    if (clean || ownership_.Head(id).low || options_.bucket_count == 1) {
      s = b->Prepare(clean);
      if (!s.ok()) return s;
    }
    rotation.push_back(b.get());
    ready.emplace(id, std::move(b));
  }
  // Recovery can span several refresh periods. Discard a superseded target before admitting a caller.
  if (options_.shard_count > 1) {
    Target latest;
    s = Observe(latest);
    if (!s.ok()) return s;
    if (!latest.elected || latest.ids != next.ids || latest.plan.Revision() < next.plan.Revision())
      return {KYTESTORE_BUSY};
    next.plan = std::move(latest.plan);
  }
  std::unique_lock lock(gate_);
  if (stopping_ || !ownership_.Live()) return {KYTESTORE_CONFLICT};
  eviction_.Start(std::move(rotation));
  routes_ = std::move(next.plan);
  installed_ = std::move(next.ids);
  buckets_.swap(ready);
  active_ = true;
  rollback.committed = true;
  return {};
}

void Shard::Retire(bool drain) {
  if (!active_) return;
  Buckets old;
  eviction_.Cancel();  // Wake queued Puts before waiting on their shared gate.
  {
    // Drain in-flight calls before the last barrier. New calls see BUSY throughout the transfer.
    std::unique_lock lock(gate_);
    active_ = false;
    installed_.clear();
    old.swap(buckets_);
  }
  eviction_.Stop();  // Drain all logical deletions before the last explicit barrier.
  if (drain && ownership_.Live()) {
    auto s = Publish(old, true);
    if (!s.ok()) std::fprintf(stderr, "kytestore-cache drain shard=%u status=%d\n", self_.shard_id, s.code);
    for (auto& [id, b] : old) b->Collect();
  }
  old.clear();  // Join RocksDB flush and compaction jobs before releasing the grant or installing its successor.
  ownership_.Release();
}

Status Shard::Publish(Buckets& buckets, bool manual) {
  for (auto& [id, b] : buckets) {
    if (!ownership_.Live()) return {KYTESTORE_CONFLICT};
    auto s = b->Flush(manual);
    if (!s.ok()) return s;
  }
  return ownership_.Live() ? Status{} : Status{KYTESTORE_CONFLICT};
}

Status Shard::Flush() {
  if (options_.peer.read_only) return {KYTESTORE_UNSUPPORTED};
  std::lock_guard lock(control_);
  if (!active_ || stopping_) return {KYTESTORE_BUSY};
  auto s = Publish(buckets_, true);
  Wake();
  return s;
}

void Shard::Maintain() {
  const auto stable = std::chrono::milliseconds(ownership_.RenewalPeriodMs());
  const auto tick = std::min(std::chrono::milliseconds(250), stable);
  auto due = std::chrono::steady_clock::now() + tick;
  while (!stopping_) {
    {
      std::unique_lock lock(wake_mutex_);
      wake_.wait_for(lock, tick, [&] { return signaled_ || stopping_; });
      signaled_ = false;
    }
    std::lock_guard lock(control_);
    if (stopping_) return;
    try {
      const auto now = std::chrono::steady_clock::now();
      if (now >= due || (active_ && !ownership_.Live())) {
        auto s = Reconcile(false);
        if (!s.ok() && s.code != KYTESTORE_BUSY && s.code != KYTESTORE_CLOSED && s.code != KYTESTORE_UNAVAILABLE)
          std::fprintf(stderr, "kytestore-cache acquire shard=%u status=%d %s\n", self_.shard_id, s.code,
                       s.message.c_str());
        // Stable writers, readers and standbys check the map once per renewal period. Verify a
        // changed set sooner and retry outstanding transfers without waiting an entire period.
        due = now + (s.ok() && !pending_valid_ ? stable : tick);
      }
      if (active_ && ownership_.Live()) {
        auto s = Publish(buckets_, false);
        if (!s.ok()) std::fprintf(stderr, "kytestore-cache native flush shard=%u status=%d\n", self_.shard_id, s.code);
        for (auto& [id, b] : buckets_) b->Collect();
      }
    } catch (const std::exception& e) {
      std::fprintf(stderr, "kytestore-cache shard=%u %s\n", self_.shard_id, e.what());
    }
  }
}

Status Shard::Apply(Operation op, std::string_view key, std::string_view value, uint64_t ttl, std::string& result) {
  if (options_.peer.read_only) return {KYTESTORE_UNSUPPORTED};
  const auto id = Cache::BucketForKey(key, options_.bucket_count);
  std::shared_lock lock(gate_);
  if (stopping_) return {KYTESTORE_UNAVAILABLE};
  if (!active_) return {KYTESTORE_BUSY};
  auto found = buckets_.find(id);
  if (found == buckets_.end()) return {KYTESTORE_BUSY};
  std::string output;
  auto s = found->second->Apply(op, key, value, ttl, output);
  if (op == Operation::Put && s.code == KYTESTORE_BUSY) s = eviction_.Admit(*found->second, key, value, ttl);
  if (!ownership_.Live()) {
    Wake();
    // A pause can invalidate either a hit or a miss. Preserve a storage error that revoked the grant.
    if (s.ok() || s.code == KYTESTORE_NOT_FOUND) return {KYTESTORE_CONFLICT};
  }
  if (s.ok() && (op == Operation::Get || op == Operation::Exist)) result.swap(output);
  return s;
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

Status Shard::Handle(std::string_view request, std::string& result) {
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
  if (request.starts_with(kPeerGet)) return Apply(Operation::Get, request.substr(kPeerGet.size()), {}, 0, result);
  if (request.starts_with(kPeerExist)) return Apply(Operation::Exist, request.substr(kPeerExist.size()), {}, 0, result);
  return {KYTESTORE_PROTOCOL_ERROR};
}

Status Shard::BucketOwner(uint32_t bucket, uint64_t& sdk_id) const {
  if (bucket >= options_.bucket_count) return {KYTESTORE_OUT_OF_RANGE};
  uint16_t route;
  {
    std::shared_lock lock(gate_);
    route = routes_.Route(bucket, options_.shard_count);
  }
  auto s = peer_.CachedWriter(route, sdk_id);
  // A vacant writer is a routing failure. Only the owner's KV reply may report a missing key.
  return s.code == KYTESTORE_NOT_FOUND ? Status{KYTESTORE_UNAVAILABLE} : s;
}

Status Shard::Read(Operation op, std::string_view key, std::string& result) try {
  if (!options_.peer.read_only) return Apply(op, key, {}, 0, result);
  uint64_t owner = 0;
  auto s = BucketOwner(Cache::BucketForKey(key, options_.bucket_count), owner);
  if (!s.ok()) return s;
  std::string request(op == Operation::Get ? kPeerGet : kPeerExist);
  s = peer_.Call(owner, request.append(key), result);
  if (s.code == KYTESTORE_OUTCOME_UNKNOWN) return {KYTESTORE_UNAVAILABLE, "peer read interrupted", s.cause_code};
  return s;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}
}  // namespace kytestore::cache
