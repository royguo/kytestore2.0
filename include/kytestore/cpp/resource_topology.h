#pragma once
#include <map>
#include <vector>

#include "kytestore/c/resource_topology.h"
#include "kytestore/cpp/sdk.h"

namespace kytestore {
struct ResourceChange {
  uint64_t resource_id;         // Plugin-defined resource; zero is valid.
  std::string_view from_group;  // Expected owner; empty means unassigned.
  std::string_view to_group;    // Desired owner; empty removes the assignment.
};
class ResourceSnapshot {
 public:
  using Groups = std::map<std::string, std::vector<uint64_t>, std::less<>>;
  uint64_t Revision() const { return revision_; }
  const Groups& OwnerGroups() const { return groups_; }
  // A known group with no holdings returns an empty vector. An unknown group returns nullptr.
  const std::vector<uint64_t>* ResourcesOf(std::string_view group) const {
    auto found = groups_.find(group);
    return found == groups_.end() ? nullptr : &found->second;
  }
  // An empty view denotes an unassigned resource. Views remain valid while this snapshot is unchanged.
  std::string_view OwnerOf(uint64_t resource) const {
    auto found = owners_.find(resource);
    return found == owners_.end() ? std::string_view{} : std::string_view(found->second);
  }

 private:
  friend class ResourceTopology;
  uint64_t revision_ = 0;                   // Version of all groups and holdings in this immutable snapshot.
  Groups groups_;                           // Stable group names mapped to their increasing resource IDs.
  std::map<uint64_t, std::string> owners_;  // Reverse lookup for a caller routing by resource.
};
class ResourceTopology {
 public:
  ResourceTopology(const Sdk& sdk, uint16_t namespace_id, std::string directory = {})
      : client_(sdk.NativeHandle()), ns_(namespace_id), directory_(std::move(directory)) {}
  Status ReadAssignments(ResourceSnapshot& result) const {
    kytestore_resource_snapshot_t raw{};
    auto s = detail::BlobStatus(kytestore_blob_read_assignments(client_, Scope(), &raw));
    if (!s.ok()) return s;
    try {
      ResourceSnapshot snapshot;
      snapshot.revision_ = raw.revision;
      for (size_t i = 0; i < raw.group_count; ++i) {
        const auto& group = raw.groups[i];
        std::string owner(group.name.data, group.name.size);
        auto& ids = snapshot.groups_[owner];
        if (group.count) ids.assign(group.resources, group.resources + group.count);
        for (uint64_t resource : ids) snapshot.owners_.emplace(resource, owner);
      }
      result = std::move(snapshot);
    } catch (const std::bad_alloc&) {
      s = detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, 0});
    }
    kytestore_blob_resource_snapshot_free(&raw);
    return s;
  }
  // Move a set between owner roles in one revision. Empty endpoints claim or release resources.
  Status TransferResources(uint64_t expected_revision, std::string_view request_id, std::string_view from_group,
                           std::string_view to_group, const std::vector<uint64_t>& resources,
                           uint64_t& committed_revision) const try {
    if (resources.size() > KYTESTORE_RESOURCE_BATCH_MAX) return detail::BlobStatus({KYTESTORE_INVALID_ARGUMENT, 0});
    std::vector<ResourceChange> changes;
    changes.reserve(resources.size());
    for (auto id : resources) changes.push_back({id, from_group, to_group});
    return ApplyAssignments(expected_revision, request_id, changes, committed_revision);
  } catch (const std::bad_alloc&) {
    return detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, 0});
  }
  Status ApplyAssignments(uint64_t expected_revision, std::string_view request_id,
                          const std::vector<ResourceChange>& changes, uint64_t& committed_revision) const try {
    if (changes.size() > KYTESTORE_RESOURCE_BATCH_MAX) return detail::BlobStatus({KYTESTORE_INVALID_ARGUMENT, 0});
    std::vector<kytestore_resource_change_t> native;
    native.reserve(changes.size());
    for (const auto& c : changes)
      native.push_back({c.resource_id, detail::BlobView(c.from_group), detail::BlobView(c.to_group)});
    return detail::BlobStatus(kytestore_blob_apply_assignments(client_, Scope(), expected_revision,
                                                               detail::BlobView(request_id), native.data(),
                                                               native.size(), &committed_revision));
  } catch (const std::bad_alloc&) {
    return detail::BlobStatus({KYTESTORE_OUT_OF_MEMORY, 0});
  }

 private:
  kytestore_resource_scope_t Scope() const { return {ns_, detail::BlobView(directory_)}; }
  kytestore_blob_client_t* client_;  // Borrowed; the SDK must outlive this facade.
  uint16_t ns_;                      // Business namespace, zero selects default.
  std::string directory_;            // Optional independent assignment map.
};
}  // namespace kytestore
