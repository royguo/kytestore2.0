#include <system_error>

#include "bucket/bucket.h"
#include "descriptor.h"
namespace kytestore::cache {
struct Cache::Instance {
  Instance(const Sdk& sdk, const TopologyScope& scope) : topology(sdk, scope) {}
  ~Instance() {
    if (bucket) bucket->Stop();  // Reject new peer reads and flush before leaving the RS membership.
  }
  PluginTopology topology;         // Provides namespace- and instance-scoped snapshots to the owner.
  std::unique_ptr<Bucket> bucket;  // Present only for the supported one-shard, one-bucket geometry.
  PeerConnection peer;             // Destroyed before the bucket, after its last callback returns.
  uint32_t bucket_count = 0;       // Valid bucket IDs are in [0, bucket_count).
  BlobId descriptor{};             // Immutable MS-published cache configuration.
};
Cache::Cache() = default;
Cache::~Cache() = default;
void Cache::Close() { instance_.reset(); }
PeerInfo Cache::Info() const { return instance_ ? instance_->peer.Info() : PeerInfo{}; }
BlobId Cache::DescriptorId() const { return instance_ ? instance_->descriptor : BlobId{}; }
Status Cache::Topology(TopologySnapshot& snapshot) const {
  return instance_ ? instance_->topology.List(snapshot) : Status{KYTESTORE_CLOSED};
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
  if (o.shard_count == 1 && o.bucket_count == 1) {
    std::string identity;
    s = FormatBlobId(next->descriptor, identity);
    if (!s.ok()) return s;
    next->bucket = std::make_unique<Bucket>(sdk, next->topology, o, std::move(identity));
  }
  s = next->peer.Open(sdk, scope, o.peer,
                      [bucket = next->bucket.get()](uint64_t, std::string_view req, std::string& out) {
                        return bucket ? bucket->Handle(req, out) : Status{KYTESTORE_UNSUPPORTED};
                      });
  if (s.ok() && next->bucket) s = next->bucket->Start(next->peer.Info().sdk_id, o.recovery_policy);
  if (s.ok()) instance_ = std::move(next);
  return s;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
} catch (const std::system_error&) {
  return {KYTESTORE_UNAVAILABLE};
}
static Status Unavailable(bool open) { return {open ? KYTESTORE_UNSUPPORTED : KYTESTORE_CLOSED}; }
Status Cache::Put(std::string_view key, std::string_view value, uint64_t ttl) const {
  if (!instance_ || !instance_->bucket) return Unavailable(bool(instance_));
  std::string unused;
  return instance_->bucket->Apply(Operation::Put, key, value, ttl, unused);
}
Status Cache::Get(std::string_view key, std::string& value) const {
  if (!instance_ || !instance_->bucket) return Unavailable(bool(instance_));
  return instance_->bucket->Read(instance_->peer, Operation::Get, key, value);
}
Status Cache::Delete(std::string_view key) const {
  if (!instance_ || !instance_->bucket) return Unavailable(bool(instance_));
  std::string unused;
  return instance_->bucket->Apply(Operation::Delete, key, {}, 0, unused);
}
Status Cache::Exist(std::string_view key, bool& found) const {
  if (!instance_ || !instance_->bucket) return Unavailable(bool(instance_));
  std::string result;
  auto s = instance_->bucket->Read(instance_->peer, Operation::Exist, key, result);
  if (s.ok()) {
    if (result != "0" && result != "1") return {KYTESTORE_PROTOCOL_ERROR};
    found = result == "1";
  }
  return s;
}
Status Cache::Touch(std::string_view key, uint64_t ttl) const {
  if (!instance_ || !instance_->bucket) return Unavailable(bool(instance_));
  std::string unused;
  return instance_->bucket->Apply(Operation::Touch, key, {}, ttl, unused);
}
Status Cache::Flush() const {
  return instance_ && instance_->bucket ? instance_->bucket->Flush() : Unavailable(bool(instance_));
}
}  // namespace kytestore::cache
