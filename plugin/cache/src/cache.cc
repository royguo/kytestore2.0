#include <system_error>

#include "directory.h"
namespace kytestore::cache {
struct Cache::Instance {
  Instance(const Sdk& sdk, const TopologyScope& scope) : topology(sdk, scope) {}
  PluginTopology topology;  // Provides namespace- and instance-scoped snapshots to the owner.
  PeerConnection peer;      // Independent listener, pool and membership lease.
  BlobId descriptor{};      // Immutable MS-published cache configuration.
};
Cache::Cache() = default;
Cache::~Cache() = default;
void Cache::Close() { instance_.reset(); }
PeerInfo Cache::Info() const { return instance_ ? instance_->peer.Info() : PeerInfo{}; }
BlobId Cache::DescriptorId() const { return instance_ ? instance_->descriptor : BlobId{}; }
Status Cache::Topology(TopologySnapshot& snapshot) const {
  return instance_ ? instance_->topology.List(snapshot) : Status{KYTESTORE_CLOSED};
}
Status Cache::Initialize(const Sdk& sdk, const Options& o) try {
  if (instance_) return {KYTESTORE_ALREADY_EXISTS, "cache handle is already open"};
  TopologyScope scope{};
  auto s = Directory::Scope(o, scope);
  if (!s.ok()) return s;
  auto next = std::make_unique<Instance>(sdk, scope);
  s = Directory(sdk, scope, o).Open(next->descriptor);
  if (!s.ok()) return s;
  // An SDK becomes routable only after verifying the immutable directory contract.
  s = next->peer.Open(sdk, scope, o.peer,
                      [](uint64_t, std::string_view, std::string&) { return Status{KYTESTORE_UNSUPPORTED}; });
  if (s.ok()) instance_ = std::move(next);
  return s;
} catch (const std::bad_alloc&) {
  return {KYTESTORE_OUT_OF_MEMORY};
} catch (const std::system_error&) {
  return {KYTESTORE_UNAVAILABLE};
}
static Status Unimplemented(bool open) { return {open ? KYTESTORE_UNSUPPORTED : KYTESTORE_CLOSED}; }
Status Cache::Put(std::string_view, std::string_view, uint64_t) const { return Unimplemented(bool(instance_)); }
Status Cache::Get(std::string_view, std::string&) const { return Unimplemented(bool(instance_)); }
Status Cache::Delete(std::string_view) const { return Unimplemented(bool(instance_)); }
Status Cache::Exist(std::string_view, bool&) const { return Unimplemented(bool(instance_)); }
Status Cache::Touch(std::string_view, uint64_t) const { return Unimplemented(bool(instance_)); }
}  // namespace kytestore::cache
