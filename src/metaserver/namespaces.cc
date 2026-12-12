#include <algorithm>

#include "metaserver/blob_usage.h"
#include "metaserver/service.h"

namespace kyte::meta {
static constexpr uint16_t kDefault = KYTESTORE_DEFAULT_NAMESPACE_ID;
static constexpr std::string_view kDefaultName = "default";

Status Service::RequireNamespace(Call& call, uint16_t id) {
  if (id == kDefault) return {};
  const auto known = [&] {
    std::shared_lock lock(namespaces_mutex_);
    return known_namespaces_.test(id);
  };
  if (known()) return {};
  // Reject misrouted or expired calls before they can wait behind another caller's registry scan.
  if (auto invalid = ValidateCall(call); !invalid.ok()) return invalid;
  const v2::local::IoDeadline deadline(call.timeout_us);
  std::unique_lock refresh(namespace_refresh_, std::defer_lock);
  if (deadline.ExpiresUs() == UINT64_MAX)
    refresh.lock();
  else if (!refresh.try_lock_for(std::chrono::microseconds(deadline.Remaining())))
    return {KYTESTORE_DEADLINE_EXCEEDED, "timed out waiting for namespace refresh"};
  const auto expired = [] { return Status{KYTESTORE_DEADLINE_EXCEEDED, "namespace refresh deadline expired"}; };
  call.timeout_us = deadline.Remaining();
  if (!call.timeout_us) return expired();
  if (known()) return {};
  // IDs survive rename and soft deletion. Publish only a complete, committed snapshot;
  // an unknown ID can become valid on another MS immediately after this lookup.
  std::bitset<65536> registered;
  auto status = Transact(call, Access::ReadMap, [&](Transaction& tx) -> Status {
    registered.reset();
    for (uint64_t first = kDefault + 1; first <= UINT16_MAX;) {
      if (deadline.Expired()) return expired();
      auto keys = tx.Keys({Table::Namespace, first}, {Table::Namespace, UINT16_MAX}, 256);
      for (const auto& key : keys) {
        if (key.table != Table::Namespace || key.owner < first || key.owner > UINT16_MAX || key.index ||
            !key.name.empty())
          return {KYTESTORE_CORRUPTION, "invalid namespace registry key"};
        registered.set(key.owner);
      }
      if (keys.size() < 256) break;
      first = keys.back().owner + 1;
    }
    return {};
  });
  if (!status.ok()) return status;
  std::unique_lock lock(namespaces_mutex_);
  known_namespaces_ |= registered;
  call.timeout_us = deadline.Remaining();
  if (!call.timeout_us) return expired();
  return known_namespaces_.test(id) ? Status{} : Status{KYTESTORE_NAMESPACE_NOT_FOUND, "unknown namespace ID"};
}

Status Service::CreateNamespace(const Mutation& m, uint16_t id, std::string_view name, std::string_view description) {
  std::monostate unused;
  auto s = Decide(
      m, MutationMethod::CreateNamespace, 0, Arguments().Add(id).Add(name).Add(description), unused,
      [&](Transaction& tx, Change&) -> Status {
        if (!id || !BlobValidation::ValidNamespaceName(name) || !BlobValidation::ValidNamespaceDescription(description))
          return {KYTESTORE_INVALID_ARGUMENT, "invalid namespace ID, name or description"};
        // Both claims and the replay receipt commit together. A duplicate rolls back either tentative claim.
        if (id == kDefault || name == kDefaultName ||
            !tx.InsertIfAbsent({Table::Namespace, id},
                               kytestore::BlobNamespace{id, std::string(name), std::string(description)}) ||
            !tx.InsertIfAbsent({Table::NamespaceName, 0, 0, std::string(name)}, uint64_t{id}))
          return {KYTESTORE_ALREADY_EXISTS, "namespace ID or name is occupied"};
        return {};
      });
  if (s.ok()) {
    std::unique_lock lock(namespaces_mutex_);
    known_namespaces_.set(id);
  }
  return s;
}

Status Service::RenameNamespace(const Mutation& m, uint16_t id, std::string_view name) {
  std::monostate unused;
  return Decide(
      m, MutationMethod::RenameNamespace, 0, Arguments().Add(id).Add(name), unused,
      [&](Transaction& tx, Change&) -> Status {
        if (!id || !BlobValidation::ValidNamespaceName(name))
          return {KYTESTORE_INVALID_ARGUMENT, "invalid namespace ID or name"};
        if (id == kDefault) return {KYTESTORE_CONFLICT, "the default namespace is permanent"};
        const StoreKey key{Table::Namespace, id};
        const auto* existing = tx.Get<kytestore::BlobNamespace>(key);
        if (!existing) return {KYTESTORE_NAMESPACE_NOT_FOUND, "unknown namespace ID"};
        if (existing->soft_deleted) return {KYTESTORE_CONFLICT, "a deleted namespace retains its name"};
        if (name == existing->name) return {};
        if (name == kDefaultName || !tx.InsertIfAbsent({Table::NamespaceName, 0, 0, std::string(name)}, uint64_t{id}))
          return {KYTESTORE_ALREADY_EXISTS, "namespace name is occupied"};
        auto record = *existing;
        tx.Erase({Table::NamespaceName, 0, 0, record.name});
        record.name = name;
        tx.Put(key, std::move(record));
        return {};
      });
}

Status Service::SoftDeleteNamespace(const Mutation& m, uint16_t id) {
  std::monostate unused;
  return Decide(m, MutationMethod::SoftDeleteNamespace, 0, Arguments().Add(id), unused,
                [&](Transaction& tx, Change&) -> Status {
                  if (!id) return {KYTESTORE_INVALID_ARGUMENT, "invalid namespace ID"};
                  if (id == kDefault) return {KYTESTORE_CONFLICT, "the default namespace is permanent"};
                  const StoreKey key{Table::Namespace, id};
                  const auto* existing = tx.Get<kytestore::BlobNamespace>(key);
                  if (!existing) return {KYTESTORE_NAMESPACE_NOT_FOUND, "unknown namespace ID"};
                  if (!existing->soft_deleted) {
                    auto record = *existing;
                    record.soft_deleted = true;
                    tx.Put(key, std::move(record));
                  }
                  return {};
                });
}

Status Service::ListNamespaces(const Call& c, uint16_t after_id, uint32_t limit, kytestore::NamespacePage& out) {
  out = {};
  if (!limit || limit > KYTESTORE_NAMESPACE_PAGE_MAX)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid namespace page limit"};
  kytestore::NamespacePage page;
  auto s = Transact(c, Access::ReadMap, [&](Transaction& tx) -> Status {
    page = {};
    if (!after_id) page.entries.push_back({kDefault, std::string(kDefaultName), {}, false});
    const auto first = uint64_t{std::max(after_id, kDefault)} + 1;
    if (first > UINT16_MAX) return {};
    for (auto& [key, row] :
         tx.Range({Table::Namespace, first}, {Table::Namespace, UINT16_MAX}, limit + 1 - page.entries.size())) {
      if (page.entries.size() == limit) {
        page.has_more = true;
        break;
      }
      auto& record = std::get<kytestore::BlobNamespace>(row);
      if (record.id != key.owner) return {KYTESTORE_CORRUPTION, "namespace ID and key disagree"};
      page.entries.push_back(std::move(record));
    }
    return {};
  });
  if (s.ok()) out = std::move(page);
  return s;
}

Status Service::ReadNamespaceUsage(const Call& c, uint16_t ns, uint64_t after, NamespaceUsagePage& out) {
  ns = kytestore::ResolveNamespaceId(ns);
  if (after >= kytestore::kMaxBlobSequence) return {KYTESTORE_INVALID_ARGUMENT, "invalid usage cursor"};
  auto call = c;
  if (auto s = RequireNamespace(call, ns); !s.ok()) return s;
  // IDs are ordered within each namespace. Scan the Blob table once, independent of aliases.
  // Never hold a transaction between pages or update counters in Create, Sync or Unlink.
  const uint64_t base = uint64_t{ns} << KYTESTORE_BLOB_SEQUENCE_BITS;
  const StoreKey first{Table::Blob, base | (after + 1)}, last{Table::Blob, base | kytestore::kMaxBlobSequence};
  NamespaceUsagePage page;
  auto s = Transact(call, Access::ReadMap, [&](Transaction& tx) -> Status {
    page = {};
    auto rows = tx.Range(first, last, NamespaceUsagePage::kRows + 1);
    if (rows.size() > NamespaceUsagePage::kRows) {
      rows.pop_back();
      page.next = rows.back().first.owner & kytestore::kMaxBlobSequence;
    }
    for (const auto& [key, row] : rows) {
      const auto& blob = std::get<BlobRecord>(row);
      if (blob.deleted) continue;
      const auto& v = blob.state;
      kytestore::NamespaceUsage part;
      // Group rotation can publish a sealed prefix and front truncation can release part of it
      // before the next Sync. Count that retained prefix without probing the active Group.
      const auto end = std::max(v.sealed_prefix_end, v.published_end);
      if (v.blob.low != key.owner || v.blob.high != cluster_id_ || end > v.CapacityEnd() ||
          !BlobUsage::Estimate(v.first_valid_offset, end, v.replica_type, v.replica_count, v.ec, part))
        return {KYTESTORE_CORRUPTION, "invalid Blob usage record"};
      if (!BlobUsage::Add(page.usage, part)) return {KYTESTORE_OUT_OF_RANGE};
    }
    return {};
  });
  if (s.ok()) out = page;
  return s;
}
}  // namespace kyte::meta
