#pragma once
#include <algorithm>
#include <vector>

#include "kytestore/c/topology.h"
#include "kytestore/cpp/sdk.h"

namespace kytestore {
using TopologyTicket = kytestore_topology_ticket_t;
using TopologyMember = kytestore_topology_member_t;
struct TopologyScope {
  uint16_t namespace_id;  // Zero selects the default business namespace.
  std::string group;      // Plugin-selected instance directory.
  uint16_t shard_count;   // Required, immutable for the lifetime of the directory.
  kytestore_topology_scope_t Native() const { return {namespace_id, detail::BlobView(group), shard_count}; }
};
namespace blob::peer {
class Runtime;
}
class TopologySnapshot {
 public:
  const std::vector<TopologyMember>& Members() const { return members_; }
  const TopologyMember* Find(uint64_t id) const {
    auto it =
        std::lower_bound(members_.begin(), members_.end(), id, [](const auto& m, uint64_t n) { return m.sdk_id < n; });
    return it != members_.end() && it->sdk_id == id ? &*it : nullptr;
  }
  const TopologyMember* Writer(uint16_t shard) const {
    return shard < writers_.size() && writers_[shard] ? &members_[writers_[shard] - 1] : nullptr;
  }
  const TopologyMember* BucketOwner(uint64_t bucket) const {
    if (active_.empty()) return nullptr;
    const auto shard = static_cast<uint16_t>(bucket % writers_.size());
    if (auto* owner = Writer(shard)) return owner;
    const auto n = active_.size();
    const auto rank = (bucket / writers_.size() % n) * (writers_.size() - n) + missing_[shard];
    return Writer(active_[rank % n]);
  }

 private:
  friend class PluginTopology;
  friend class blob::peer::Runtime;
  void Assign(uint16_t shards, const kytestore_topology_snapshot_t& raw) {
    if (raw.count) members_.assign(raw.members, raw.members + raw.count);
    writers_.resize(shards);
    missing_.resize(shards);
    for (size_t i = 0; i < members_.size(); ++i) {
      const auto& m = members_[i];
      if (!m.read_only && !writers_[m.shard_id]) writers_[m.shard_id] = i + 1;
    }
    uint16_t empty = 0;
    for (size_t i = 0; i < shards; ++i) {
      if (writers_[i])
        active_.push_back(static_cast<uint16_t>(i));
      else
        missing_[i] = empty++;
    }
  }
  std::vector<TopologyMember> members_;  // Immutable, in ascending registration order.
  std::vector<size_t> writers_;          // First live writable member position plus one per shard.
  std::vector<uint16_t> active_;         // Shards with an eligible writer.
  std::vector<uint16_t> missing_;        // Rank of each unowned shard for balanced takeover.
};
class PluginTopology {
 public:
  PluginTopology(const Sdk& sdk, TopologyScope scope) : client_(sdk.NativeHandle()), scope_(std::move(scope)) {}
  Status Join(uint32_t ipv4, uint16_t port, bool read_only, uint32_t ttl_ms, TopologyTicket& ticket) const {
    return detail::BlobStatus(
        kytestore_blob_topology_join(client_, scope_.Native(), ipv4, port, read_only, ttl_ms, &ticket));
  }
  Status Renew(TopologyTicket& t) const {
    return detail::BlobStatus(kytestore_blob_topology_renew(client_, scope_.Native(), &t));
  }
  Status Leave(const TopologyTicket& t) const {
    return detail::BlobStatus(kytestore_blob_topology_leave(client_, scope_.Native(), &t));
  }
  Status List(TopologySnapshot& result) const {
    kytestore_topology_snapshot_t raw{};
    auto s = detail::BlobStatus(kytestore_blob_topology_list(client_, scope_.Native(), &raw));
    if (!s.ok()) return s;
    try {
      TopologySnapshot next;
      next.Assign(scope_.shard_count, raw);
      result = std::move(next);
    } catch (const std::bad_alloc&) {
      s = detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, 0});
    }
    kytestore_blob_topology_snapshot_free(&raw);
    return s;
  }

 private:
  kytestore_blob_client_t* client_;  // Borrowed, the Blob SDK must outlive this facade.
  TopologyScope scope_;              // Namespace-local plugin directory.
};
}  // namespace kytestore
