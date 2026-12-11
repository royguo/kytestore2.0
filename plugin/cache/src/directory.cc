#include "directory.h"

#include <unistd.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <thread>

namespace kytestore::cache {
static constexpr size_t kDescriptorBytes = 512;
static constexpr uint32_t kGrantMs = 15000;
static constexpr std::string_view kMagic = "KyteStoreCache/1\n";
Status Directory::Scope(const Options& o, TopologyScope& out) {
  if (!o.capacity_bytes || !o.shard_count || !o.bucket_count || !o.wait_ms || !o.peer.advertise_ipv4)
    return {KYTESTORE_INVALID_ARGUMENT,
            "capacity, shard count, bucket count, wait budget and advertised address are required"};
  auto peer = kytestore_blob_peer_validate_options(o.peer);
  if (peer.code) return {peer.code, "invalid peer options"};
  std::string_view path = o.directory;
  if (std::any_of(path.begin(), path.end(), [](unsigned char c) { return c < 32 || c == 127; }))
    return {KYTESTORE_INVALID_ARGUMENT, "control byte in cache directory"};
  std::string canonical = "cache";
  while (!path.empty()) {
    auto slash = path.find('/');
    auto part = path.substr(0, slash);
    if (part == "..") return {KYTESTORE_INVALID_ARGUMENT, "parent component in cache directory"};
    if (!part.empty() && part != ".") {
      if (part.size() + 1 > 128 - canonical.size()) return {KYTESTORE_INVALID_ARGUMENT, "cache directory too long"};
      canonical.push_back('/');
      canonical.append(part);
    }
    if (slash == path.npos) break;
    path.remove_prefix(slash + 1);
  }
  if (canonical == "cache") return {KYTESTORE_INVALID_ARGUMENT, "empty cache directory"};
  out = {ResolveNamespaceId(o.namespace_id), std::move(canonical), o.shard_count};
  return {};
}
Directory::Directory(const Sdk& sdk, const TopologyScope& scope, const Options& options)
    : sdk_(sdk), scope_(scope), options_(options) {
  // Length-prefix the directory so a nested instance cannot fall inside its parent's candidate prefix.
  prefix_ = "__kytestore_cache/" + std::to_string(scope.group.size()) + "/" + scope.group + "/descriptor/";
  descriptor_ = std::string(kMagic) + std::to_string(scope.namespace_id) + "\n" + scope.group + "\n" +
                std::to_string(options.capacity_bytes) + "\n" + std::to_string(scope.shard_count) + "\n" +
                std::to_string(options.bucket_count) + "\n";
}
Status Directory::Verify(BlobId id) const {
  BlobHandle reader;
  auto s = sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, reader);
  if (!s.ok()) return s;
  std::array<char, kDescriptorBytes + 1> buffer{};
  size_t read = 0;
  s = reader.PRead(0, buffer.data(), buffer.size(), read);
  auto closed = reader.Close();
  if (!s.ok()) return s;
  if (!closed.ok()) return closed;
  std::string_view bytes(buffer.data(), read);
  if (bytes == descriptor_) return {};
  if (read > kDescriptorBytes || bytes.substr(0, kMagic.size()) != kMagic)
    return {KYTESTORE_CORRUPTION, "invalid cache descriptor"};
  bytes.remove_prefix(kMagic.size());
  std::array<std::string_view, 5> fields{};
  for (auto& f : fields) {
    auto end = bytes.find('\n');
    if (!end || end == bytes.npos) return {KYTESTORE_CORRUPTION, "truncated cache descriptor"};
    f = bytes.substr(0, end);
    bytes.remove_prefix(end + 1);
  }
  if (!bytes.empty() || fields[0] != std::to_string(scope_.namespace_id) || fields[1] != scope_.group)
    return {KYTESTORE_CORRUPTION, "cache descriptor identity mismatch"};
  uint64_t maxima[] = {UINT64_MAX, UINT16_MAX, UINT32_MAX};
  for (size_t i = 0; i < 3; ++i) {
    uint64_t n = 0;
    auto f = fields[i + 2];
    auto [end, ec] = std::from_chars(f.data(), f.data() + f.size(), n);
    if (ec != std::errc{} || end != f.data() + f.size() || !n || n > maxima[i] || f.front() == '0')
      return {KYTESTORE_CORRUPTION, "malformed cache geometry"};
  }
  return {KYTESTORE_CONFLICT, "cache capacity, shard count or bucket count differs from its directory"};
}
Status Directory::Write(const std::string& name, BlobId& id) const {
  BlobCreateOptions create{};
  create.namespace_id = scope_.namespace_id;
  create.capacity_bytes = kDescriptorBytes;
  create.blob_name = name;
  create.expected_blob_size_bytes = kDescriptorBytes;
  auto s = sdk_.CreateBlob(create, id);
  if (!s.ok()) return s;
  BlobHandle writer;
  s = sdk_.OpenBlob(id, BlobOpenMode::Append, writer);
  if (!s.ok()) return s;
  BlobAppendResult result{};
  s = writer.Append(descriptor_, result);
  uint64_t end = 0;
  if (s.ok() && (result.offset || result.length != descriptor_.size()))
    s = {KYTESTORE_CORRUPTION, "unexpected descriptor append extent"};
  if (s.ok()) s = writer.Sync(end);
  if (s.ok() && end != descriptor_.size()) s = {KYTESTORE_CORRUPTION, "descriptor sync length differs"};
  auto closed = writer.Close();
  return s.ok() ? closed : s;
}
void Directory::Collect(uint64_t fence, BlobId head) const {
  if (fence <= 1 || options_.peer.read_only) return;
  std::string after;
  for (;;) {
    BlobListPage page;
    if (!sdk_.ListBlobs(prefix_, after, 64, page, scope_.namespace_id).ok()) return;
    for (const auto& item : page.entries) {
      if (item.id.high == head.high && item.id.low == head.low) continue;
      if (item.name.compare(0, prefix_.size(), prefix_)) continue;
      auto digits = std::string_view(item.name).substr(prefix_.size());
      uint64_t generation = 0;
      auto [end, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), generation);
      if (ec == std::errc{} && end == digits.data() + digits.size() && generation && generation < fence)
        sdk_.UnlinkBlob(item.id, item.name);
    }
    if (!page.has_more || page.entries.empty()) return;
    after = page.entries.back().name;
  }
}
Status Directory::InitializeGrant(const kytestore_lease_state_t& grant, BlobId& id) const {
  // The acquire response includes the head in the same transaction as the new fence.
  // A concurrent winner might have published and released between the first inspect and this grant.
  if (grant.head.low) {
    id = grant.head;
    return Verify(id);
  }
  const auto name = prefix_ + std::to_string(grant.fence);
  BlobId candidate{};
  auto s = Write(name, candidate);
  if (!s.ok()) {
    if (candidate.low) sdk_.UnlinkBlob(candidate, name);
    return s;
  }
  s = sdk_.PublishLeaseHead(scope_.namespace_id, scope_.group, grant, candidate);
  if (s.ok()) {
    id = candidate;
    return {};
  }
  // A lost publication reply can leave a live head. Only an observed newer fence can retire this candidate.
  kytestore_lease_state_t observed{};
  auto read = sdk_.InspectLease(scope_.namespace_id, scope_.group, observed);
  if (read.ok() && observed.head.low) {
    id = observed.head;
    return Verify(id);
  }
  return s;
}
Status Directory::Open(BlobId& id) const {
  auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(options_.wait_ms);
  uint32_t delay = 5;
  uint64_t owner = 0;
  for (;;) {
    kytestore_lease_state_t state{};
    auto s = sdk_.InspectLease(scope_.namespace_id, scope_.group, state);
    if (!s.ok() && s.code != KYTESTORE_NOT_FOUND) return s;
    if (state.head.low) {
      id = state.head;
      auto verified = Verify(id);
      if (verified.ok()) Collect(state.fence, id);
      return verified;
    }
    if (options_.peer.read_only && !state.owner) return {KYTESTORE_NOT_FOUND, "cache directory does not exist"};
    if (!options_.peer.read_only && (!state.owner || state.owner == owner)) {
      if (!owner && (::getentropy(&owner, sizeof(owner)) || !owner))
        return {KYTESTORE_IO_ERROR, "cannot allocate initializer identity"};
      // Inspect can recover this opener's private grant after an ambiguous acquire acknowledgement.
      if (!state.owner) s = sdk_.AcquireLease(scope_.namespace_id, scope_.group, owner, kGrantMs, state);
      if (s.ok()) {
        struct Release {
          const Directory& directory;            // Owning SDK and resource.
          const kytestore_lease_state_t& grant;  // Fence to release on all exit paths.
          ~Release() { directory.sdk_.ReleaseLease(directory.scope_.namespace_id, directory.scope_.group, grant); }
        } release{*this, state};
        s = InitializeGrant(state, id);
        if (s.ok()) {
          Collect(state.fence, id);
          return {};
        }
        if (s.code != KYTESTORE_CONFLICT || id.low) return s;
      } else if (s.code != KYTESTORE_BUSY && s.code != KYTESTORE_OUTCOME_UNKNOWN)
        return s;
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return {KYTESTORE_DEADLINE_EXCEEDED, "timed out waiting for cache initialization"};
    std::this_thread::sleep_until(std::min(deadline, now + std::chrono::milliseconds(delay)));
    delay = std::min<uint32_t>(delay * 2, 100);
  }
}
}  // namespace kytestore::cache
