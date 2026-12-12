#include "shard/shard.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <optional>

namespace kytestore::kitecache {
Shard::Shard(const Sdk& sdk, const PeerConnection& peer, const PluginTopology& topology,
             const KiteCacheOptions& options, std::string identity)
    : sdk_(sdk),
      peer_(peer),
      topology_(topology),
      options_(options),
      identity_(std::move(identity)),
      assignments_(sdk, ResolveNamespaceId(options.namespace_id), "kitecache-buckets/" + identity_),
      ownership_(sdk, peer, options, identity_),
      cleaner_(options.house_cleaner),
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
  if (s.ok()) {
    stale_ = true;
    Wake();
  }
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
  // One ordered page can rule out many empty buckets. Never unlink at the descriptor scope.
  // Each purge is restricted to a bound, unpublished bucket, including slots with no local DB.
  std::optional<BlobListPage> initial;
  if (next.ids.size() > 1 &&
      std::any_of(next.ids.begin(), next.ids.end(), [&](uint32_t id) { return !ownership_.Head(id).low; })) {
    s = sdk_.ListBlobs(RemoteFiles::RootPrefix(identity_), {}, options_.house_cleaner.page_size, initial.emplace(),
                       ResolveNamespaceId(options_.namespace_id));
    if (!s.ok()) return s;
  }
  for (auto id : next.ids) {
    if (!ownership_.Live() || stopping_) return {KYTESTORE_CONFLICT};
    auto b = std::make_unique<Bucket>(sdk_, options_, identity_, id, ownership_, *resources_);
    if (!ownership_.Head(id).low) {
      s = b->Takeover(cleaner_, stopping_, initial ? &*initial : nullptr);
      if (!s.ok()) return s;
    }
    if (clean || ownership_.Head(id).low || options_.bucket_count == 1) {
      s = b->Prepare(clean, cleaner_);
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
  cleaner_.Start(HouseCleaner::Clock::now());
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
    if (!s.ok()) std::fprintf(stderr, "kitecache drain shard=%u status=%d\n", self_.shard_id, s.code);
    for (auto& [id, b] : old) b->Drain(cleaner_);
  }
  old.clear();  // Join RocksDB flush and compaction jobs before releasing the grant or installing its successor.
  cleaner_.Retire();
  ownership_.Release();
}

Status Shard::Publish(Buckets& buckets, bool manual) {
  // A damaged bucket must not starve later buckets of their publication or recovery pass.
  Status first;
  for (auto& [id, b] : buckets) {
    if (!ownership_.Live()) return first.ok() ? Status{KYTESTORE_CONFLICT} : first;
    auto s = b->Flush(manual);
    if (!s.ok() && first.ok()) first = std::move(s);
  }
  return !first.ok() || ownership_.Live() ? first : Status{KYTESTORE_CONFLICT};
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
  auto earliest = std::chrono::steady_clock::now() + tick;
  auto due = earliest;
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
      // Route rejections only set a hint. Even sustained peer traffic cannot force an RS query per call.
      if (now >= due || (stale_ && now >= earliest) || (active_ && !ownership_.Live())) {
        stale_ = false;
        earliest = now + tick;
        auto s = Reconcile(false);
        if (!s.ok() && s.code != KYTESTORE_BUSY && s.code != KYTESTORE_CLOSED && s.code != KYTESTORE_UNAVAILABLE)
          std::fprintf(stderr, "kitecache acquire shard=%u status=%d %s\n", self_.shard_id, s.code, s.message.c_str());
        // Stable writers, readers and standbys check the map once per renewal period. Verify a
        // changed set sooner and retry outstanding transfers without waiting an entire period.
        due = now + (s.ok() && !pending_valid_ ? stable : tick);
      }
      if (active_ && ownership_.Live()) {
        auto s = Publish(buckets_, false);
        if (!s.ok()) std::fprintf(stderr, "kitecache native flush shard=%u status=%d\n", self_.shard_id, s.code);
        cleaner_.Round(buckets_, ownership_, stopping_);
      }
    } catch (const std::exception& e) {
      std::fprintf(stderr, "kitecache shard=%u %s\n", self_.shard_id, e.what());
    }
  }
}

}  // namespace kytestore::kitecache
