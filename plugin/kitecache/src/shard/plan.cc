#include "shard/plan.h"

#include <charconv>
#include <set>

namespace kytestore::kitecache {
uint32_t KiteCache::BucketForKey(std::string_view key, uint32_t count) {
  if (!count) return UINT32_MAX;
  uint64_t hash = 14695981039346656037ULL;
  for (unsigned char byte : key) hash = (hash ^ byte) * 1099511628211ULL;
  return hash % count;
}

static std::string Group(uint16_t id) { return "shard/" + std::to_string(id); }

Status Plan::Move(const KiteCacheOptions& o, const ResourceTopology& map, uint64_t expected,
                  std::string_view request_id, const std::vector<BucketMove>& changes, uint64_t& committed) try {
  if (o.peer.read_only) return {KYTESTORE_UNSUPPORTED};
  if (changes.empty() || changes.size() > KYTESTORE_RESOURCE_BATCH_MAX) return {KYTESTORE_INVALID_ARGUMENT};
  std::set<uint32_t> ids;
  std::vector<std::string> names;
  names.reserve(2 * changes.size());
  std::vector<ResourceChange> batch;
  batch.reserve(changes.size());
  for (const auto& c : changes) {
    if (c.bucket_id >= o.bucket_count || c.from_shard >= o.shard_count || c.to_shard >= o.shard_count)
      return {KYTESTORE_OUT_OF_RANGE};
    if (c.from_shard == c.to_shard || !ids.insert(c.bucket_id).second) return {KYTESTORE_INVALID_ARGUMENT};
    const auto role = [&](uint16_t id) -> std::string_view {
      if (id == c.bucket_id % o.shard_count) return {};
      names.push_back(Group(id));
      return names.back();
    };
    batch.push_back({c.bucket_id, role(c.from_shard), role(c.to_shard)});
  }
  return map.ApplyAssignments(expected, request_id, batch, committed);
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
}

Status Plan::Load(const KiteCacheOptions& o, const ResourceTopology& map) {
  ResourceSnapshot raw;
  auto s = map.ReadAssignments(raw);
  // A concurrent commit can invalidate a continuation page. Retry the whole snapshot in the worker,
  // including when the SDK first joins during a reassignment.
  if (s.code == KYTESTORE_CONFLICT) return {KYTESTORE_BUSY, "assignment revision changed during paging"};
  if (!s.ok()) return s;
  Plan next;
  next.revision_ = raw.Revision();
  for (const auto& [group, ids] : raw.OwnerGroups()) {
    constexpr std::string_view prefix = "shard/";
    uint16_t role = 0;
    if (!group.starts_with(prefix) ||
        std::from_chars(group.data() + prefix.size(), group.data() + group.size(), role).ec != std::errc{} ||
        role >= o.shard_count || Group(role) != group)
      return {KYTESTORE_CORRUPTION, "invalid cache owner group"};
    for (auto id : ids) {
      if (id >= o.bucket_count || role == id % o.shard_count || !next.overrides_.emplace(id, role).second)
        return {KYTESTORE_CORRUPTION, "invalid bucket assignment"};
    }
  }
  *this = std::move(next);
  return {};
}

void Plan::Place(const std::vector<uint64_t>& writers) {
  active_.clear();
  vacant_.assign(writers.size(), UINT16_MAX);
  uint16_t rank = 0;
  for (size_t i = 0; i < writers.size(); ++i) {
    if (writers[i])
      active_.push_back(static_cast<uint16_t>(i));
    else
      vacant_[i] = rank++;
  }
}

uint16_t Plan::Route(uint32_t bucket, uint16_t shards) const {
  const auto found = overrides_.find(bucket);
  const auto assigned = found == overrides_.end() ? static_cast<uint16_t>(bucket % shards) : found->second;
  // The single-shard path needs no table. If all writers have left, a direct lookup reports unavailable.
  if (active_.empty() || vacant_[assigned] == UINT16_MAX) return assigned;
  // Stripe only the vacant positions in each modulo cycle. An override changes the assigned role,
  // never the original bucket's cycle. Every reader and writer uses this same policy.
  const uint64_t rank = uint64_t(bucket / shards) * (shards - active_.size()) + vacant_[assigned];
  return active_[rank % active_.size()];
}

std::vector<uint32_t> Plan::Select(const KiteCacheOptions& o, uint16_t shard) const {
  std::vector<uint32_t> ids;
  if (shard >= vacant_.size() || vacant_[shard] != UINT16_MAX) return ids;
  for (uint32_t i = 0; i < o.bucket_count; ++i)
    if (Route(i, o.shard_count) == shard) ids.push_back(i);
  return ids;
}
}  // namespace kytestore::kitecache
