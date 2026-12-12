#include <system_error>

#include "descriptor.h"
#include "shard/shard.h"
namespace kytestore::cache {
struct Cache::Instance {
  Instance(const Sdk& sdk, const TopologyScope& scope) : topology(sdk, scope) {}
  ~Instance() {
    if (shard) shard->Stop();  // Reject new peer reads and flush before leaving the RS membership.
  }
  PluginTopology topology;       // Provides namespace- and instance-scoped snapshots to the owner.
  std::unique_ptr<Shard> shard;  // Owns the local serving set and lease.
  PeerConnection peer;           // Destroyed before the shard, after its last callback returns.
  uint32_t bucket_count = 0;     // Valid bucket IDs are in [0, bucket_count).
  BlobId descriptor{};           // Immutable MS-published cache configuration.
};
Cache::Cache() = default;
Cache::~Cache() = default;
void Cache::Close() { instance_.reset(); }
PeerInfo Cache::Info() const { return instance_ ? instance_->peer.Info() : PeerInfo{}; }
BlobId Cache::DescriptorId() const { return instance_ ? instance_->descriptor : BlobId{}; }
Status Cache::Topology(TopologySnapshot& snapshot) const {
  return instance_ ? instance_->topology.List(snapshot) : Status{KYTESTORE_CLOSED};
}
Status Cache::BucketOwner(uint32_t id, uint64_t& sdk_id) const {
  return instance_ ? instance_->shard->BucketOwner(id, sdk_id) : Status{KYTESTORE_CLOSED};
}
Status Cache::GetEvictionStats(EvictionStats& stats) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  stats = instance_->shard->Stats();
  return {};
}
Status Cache::GetBucketUsage(uint32_t bucket_id, BucketUsage&) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  if (bucket_id >= instance_->bucket_count) return {KYTESTORE_OUT_OF_RANGE};
  return {KYTESTORE_UNSUPPORTED};
}
Status Cache::Initialize(const Sdk& sdk, const Options& requested) try {
  if (instance_) return {KYTESTORE_ALREADY_EXISTS, "cache handle is already open"};
  Options o = requested;
  TopologyScope scope{};
  auto s = Descriptor::Prepare(o, scope);
  if (!s.ok()) return s;
  auto next = std::make_unique<Instance>(sdk, scope);
  s = Descriptor(sdk, scope, o).Open(next->descriptor);
  if (!s.ok()) return s;
  next->bucket_count = o.bucket_count;
  // Only peers that agree on the namespace configuration may join this instance.
  std::string identity;
  s = FormatBlobId(next->descriptor, identity);
  if (!s.ok()) return s;
  next->shard = std::make_unique<Shard>(sdk, next->peer, next->topology, o, std::move(identity));
  s = next->peer.OpenWithBackgroundRoutes(
      sdk, scope, o.peer, [shard = next->shard.get()](uint64_t, std::string_view req, std::string& out) {
        return shard->Handle(req, out);
      });
  if (s.ok()) s = next->shard->Start(next->peer.Info());
  if (s.ok()) instance_ = std::move(next);
  return s;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
} catch (const std::system_error&) {
  return {KYTESTORE_UNAVAILABLE};
}
Status Cache::LocalShard(ShardSnapshot& snapshot) const {
  return instance_ ? instance_->shard->Snapshot(snapshot) : Status{KYTESTORE_CLOSED};
}
Status Cache::ReassignBuckets(uint64_t expected, std::string_view id, const std::vector<BucketMove>& changes,
                              uint64_t& revision) const {
  return instance_ ? instance_->shard->Move(expected, id, changes, revision) : Status{KYTESTORE_CLOSED};
}
Status Cache::Put(std::string_view key, std::string_view value, uint64_t ttl) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  std::string unused;
  return instance_->shard->Apply(Operation::Put, key, value, ttl, unused);
}
Status Cache::Get(std::string_view key, std::string& value) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  return instance_->shard->Read(Operation::Get, key, value);
}
Status Cache::Delete(std::string_view key) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  std::string unused;
  return instance_->shard->Apply(Operation::Delete, key, {}, 0, unused);
}
Status Cache::Exist(std::string_view key, bool& found) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  std::string result;
  auto s = instance_->shard->Read(Operation::Exist, key, result);
  if (s.ok()) {
    if (result != "0" && result != "1") return {KYTESTORE_PROTOCOL_ERROR};
    found = result == "1";
  }
  return s;
}
Status Cache::Touch(std::string_view key, uint64_t ttl) const {
  if (!instance_) return {KYTESTORE_CLOSED};
  std::string unused;
  return instance_->shard->Apply(Operation::Touch, key, {}, ttl, unused);
}
Status Cache::Flush() const { return instance_ ? instance_->shard->Flush() : Status{KYTESTORE_CLOSED}; }
}  // namespace kytestore::cache
