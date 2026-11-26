#include "kyte/meta/service.h"
#include "kyte/meta/replica_health.h"
#include "kyte/protocol/uaw_redo.h"
#include "kyte/meta/blob_validation.h"
#include <algorithm>

namespace kyte::meta {
Status Service::CreateBlob(const Mutation& m, const kytestore::BlobCreateOptions& o, BlobId& out) {
  const auto ec = BlobValidation::Layout(o.replica_type, o.ec);
  return Decide(m, MutationMethod::CreateBlob, 0,
                Arguments().Add(o), out,
                [&](Transaction& tx, Change& change) -> Status {
                  auto valid = BlobValidation::ValidateCreate(o, options_.enable_uaw);
                  if (valid)
                    return {valid, "invalid or unavailable blob creation policy"};
                  if (BlobValidation::IsEc(o.replica_type) &&
                      (ec.stripe_size_bytes / ec.data_units > options_.unit_capacity ||
                       (o.replica_type == ReplicaType::EcUaw &&
                        ec.stripe_size_bytes / ec.data_units + protocol::UawRedo::kBytes > options_.redo_capacity)))
                    return {KYTESTORE_INVALID_ARGUMENT, "stripe exceeds unit or redo capacity"};
                  const StoreKey name{Table::Name, 0, 0, std::string(o.blob_name)};
                  if (tx.Find(name))
                    return {KYTESTORE_ALREADY_EXISTS, "blob name is occupied"};
                  BlobRecord b;
                  b.state.blob = {namespace_id_, Next(tx, "blob")};
                  b.state.capacity_bytes = o.capacity_bytes;
                  b.state.replica_type = o.replica_type;
                  b.state.replica_count = BlobValidation::ResolveReplicaCount(o.replica_type, o.replica_count);
                  b.state.ec = ec;
                  b.state.map_version = b.state.link_count = 1;
                  tx.Put(name, b.state.blob.low);
                  tx.Put({Table::Alias, b.state.blob.low, 0, name.name}, b.state.blob.low);
                  Save(tx, b);
                  change.value = b.state.blob;
                  return {};
                });
}
Status Service::LookupBlobId(const Call& c, std::string_view name, BlobId& out) {
  out = {};
  if (!BlobValidation::ValidName({name.data(), name.size()}))
    return {KYTESTORE_INVALID_ARGUMENT, "invalid name"};
  BlobId result{};
  auto s = Transact(c, false, [&](Transaction& tx) -> Status {
    auto* row = tx.Get<uint64_t>({Table::Name, 0, 0, std::string(name)});
    if (!row)
      return {KYTESTORE_NOT_FOUND, "unknown blob name"};
    result = {namespace_id_, *row};
    return {};
  });
  if (s.ok())
    out = result;
  return s;
}
Status Service::HardLinkBlob(const Mutation& m, BlobId id, std::string_view name) {
  std::monostate unused;
  return Decide(m, MutationMethod::HardLinkBlob, id.low, Arguments().Add(id).Add(name), unused,
                [&](Transaction& tx, Change&) -> Status {
                  BlobRecord b;
                  auto s = Load(tx, id, b);
                  if (!s.ok())
                    return s;
                  if (!BlobValidation::ValidName({name.data(), name.size()}))
                    return {KYTESTORE_INVALID_ARGUMENT, "invalid link name"};
                  StoreKey key{Table::Name, 0, 0, std::string(name)};
                  if (tx.Find(key))
                    return {KYTESTORE_ALREADY_EXISTS, "link name is occupied"};
                  if (b.state.link_count == UINT32_MAX)
                    return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "too many names"};
                  tx.Put(key, id.low);
                  tx.Put({Table::Alias, id.low, 0, key.name}, id.low);
                  ++b.state.link_count;
                  Save(tx, b);
                  return {};
                });
}
Status Service::RenameBlob(const Mutation& m, BlobId id, std::string_view old_name, std::string_view new_name) {
  std::monostate unused;
  return Decide(
      m, MutationMethod::RenameBlob, id.low, Arguments().Add(id).Add(old_name).Add(new_name), unused,
      [&](Transaction& tx, Change&) -> Status {
        BlobRecord b;
        auto s = Load(tx, id, b);
        if (!s.ok())
          return s;
        if (!BlobValidation::ValidName({new_name.data(), new_name.size()}) ||
            !BlobValidation::ValidName({old_name.data(), old_name.size()}))
          return {KYTESTORE_INVALID_ARGUMENT, "invalid rename"};
        StoreKey old{Table::Name, 0, 0, std::string(old_name)}, next{Table::Name, 0, 0, std::string(new_name)};
        auto* bound = tx.Get<uint64_t>(old);
        if (!bound || *bound != id.low)
          return {KYTESTORE_CONFLICT, "original name no longer belongs to blob"};
        if (old == next)
          return {};
        if (tx.Find(next))
          return {KYTESTORE_ALREADY_EXISTS, "destination name is occupied"};
        tx.Erase(old);
        tx.Erase({Table::Alias, id.low, 0, old.name});
        tx.Put(next, id.low);
        tx.Put({Table::Alias, id.low, 0, next.name}, id.low);
        return {};
      });
}
Status Service::ListBlobNames(const Call& c, BlobId id, std::string_view after, uint32_t limit,
                              kytestore::BlobNamePage& out) {
  out = {};
  if (!limit || limit > KYTESTORE_BLOB_NAME_PAGE_MAX ||
      (!after.empty() && !BlobValidation::ValidName({after.data(), after.size()})))
    return {KYTESTORE_INVALID_ARGUMENT, "invalid name page"};
  kytestore::BlobNamePage page;
  auto s = Transact(c, false, [&](Transaction& tx) -> Status {
    BlobRecord b;
    auto status = Load(tx, id, b);
    if (!status.ok())
      return status;
    StoreKey first{Table::Alias, id.low, 0, std::string(after)};
    // The inclusive storage key must also fit a maximum-length cursor. A rename
    // between pages can remove the cursor row, so skip it only if it exists.
    const size_t scan_limit = limit + 1 + size_t(!after.empty());
    for (const auto& [k, row] : tx.Range(first, {Table::Alias, id.low, 1}, scan_limit)) {
      if (k.name == after) continue;
      if (page.names.size() == limit) {
        page.has_more = true;
        break;
      }
      page.names.push_back(k.name);
    }
    return {};
  });
  if (s.ok())
    out = std::move(page);
  return s;
}
Status Service::Remove(const Mutation& m, BlobId id, std::optional<std::string_view> name,
                       Decision<std::monostate>& out) {
  const auto args = Arguments::Removal(id, name);
  const auto method = name ? MutationMethod::UnlinkBlob : MutationMethod::DeleteBlob;
  return Decide(m, method, id.low, args, out, [&](Transaction& tx, Change& change) -> Status {
    const auto operation = OpKey(id.low, m.operation_id);
    if (const auto* existing = tx.Get<BlobRecord>({Table::Blob, id.low});
        existing && existing->pending == operation) {
      change.pending = true;
      return {};
    }
    BlobRecord b;
    auto s = Load(tx, id, b);
    if (!s.ok())
      return s;
    if (b.pending)
      return {KYTESTORE_BUSY, "another blob decision is pending"};
    std::string bound_name;
    if (name) {
      if (!BlobValidation::ValidName({name->data(), name->size()}))
        return {KYTESTORE_INVALID_ARGUMENT, "invalid name"};
      bound_name = *name;
    } else {
      if (b.state.link_count != 1)
        return {KYTESTORE_CONFLICT, "delete requires exactly one name"};
      auto aliases = tx.Range({Table::Alias, id.low}, {Table::Alias, id.low, 1}, 2);
      if (aliases.size() != 1)
        throw StoreFailure{{KYTESTORE_CORRUPTION, "Blob link count and alias rows disagree"}, int(Table::Alias), id.low};
      bound_name = std::move(aliases.front().first.name);
    }
    const StoreKey key{Table::Name, 0, 0, bound_name};
    auto* binding = tx.Get<uint64_t>(key);
    if (!binding || *binding != id.low)
      return {KYTESTORE_CONFLICT, "name no longer belongs to blob"};
    tx.Erase(key);
    tx.Erase({Table::Alias, id.low, 0, bound_name});
    if (!--b.state.link_count) {
      b.deleted = true;
      ++b.state.map_version;
      if (b.active) {
        b.pending = operation;
        BeginFence(tx, b);
        change.pending = true;
      } else {
        DropCandidate(tx, b);
        tx.Put({Table::Reclaim, id.low}, UINT64_MAX);
        ReleaseWriter(tx, b);
      }
    }
    Save(tx, b);
    return {};
  });
}
Status Service::UnlinkBlob(const Mutation& m, BlobId id, std::string_view name, Decision<std::monostate>& out) {
  return Remove(m, id, name, out);
}
Status Service::DeleteBlob(const Mutation& m, BlobId id, Decision<std::monostate>& out) {
  return Remove(m, id, std::nullopt, out);
}
Status Service::ReadMap(Transaction& tx, const BlobRecord& b, const ChunkRange& r, ReadView& v) const {
  v = {};
  v.state = b.state;
  const auto id = b.state.blob.low;
  if (b.active) {
    auto g = Group(tx, b.active);
    v.state.open_tail = OpenTail{g.chunk.plan, g.confirmed, g.chunk.uaw, ReplicaHealthPolicy::ReadableSlots(g)};
  }
  if (r.min_map_version > b.state.map_version ||
      (r.cursor && (r.cursor->blob.high != b.state.blob.high || r.cursor->blob.low != id ||
                    r.cursor->map_version != b.state.map_version)))
    return {KYTESTORE_CONFLICT, "stale mapping cursor"};
  if (r.length > UINT64_MAX - r.offset)
    return {KYTESTORE_OFFSET_OVERFLOW, "range overflow"};
  uint64_t start = r.cursor ? r.cursor->next_offset : r.offset;
  const uint64_t end = r.offset + r.length;
  if (start < b.state.first_valid_offset || start > b.state.capacity_bytes ||
      (!b.active && start > b.state.sealed_prefix_end))
    return {KYTESTORE_OUT_OF_RANGE, "offset outside readable range"};
  if (start < r.offset || start > end)
    return {KYTESTORE_INVALID_ARGUMENT, "cursor outside requested range"};
  if (start == end || start >= b.state.sealed_prefix_end)
    return {};
  auto previous = tx.Range({Table::Mapping, id}, {Table::Mapping, id, start}, 1, true);
  if (previous.empty())
    return {KYTESTORE_CORRUPTION, "missing mapping"};
  const auto rows = tx.Range(previous.front().first, {Table::Mapping, id, end - 1}, options_.page_size + 1);
  const auto count = std::min<size_t>(rows.size(), options_.page_size);
  std::vector<uint64_t> ids;
  ids.reserve(count);
  for (size_t i = 0; i < count; ++i) ids.push_back(std::get<uint64_t>(rows[i].second));
  auto groups = tx.ReadGroups(ids);
  if (groups.size() != count) return {KYTESTORE_CORRUPTION, "missing sealed groups"};
  for (size_t i = 0; i < count; ++i) {
    const auto offset = rows[i].first.index;
    auto& g = groups[i];
    if (g.state != GroupState::Sealed || g.chunk.plan.key.chunk_id != ids[i] || (g.blob.high != b.state.blob.high || g.blob.low != b.state.blob.low) ||
        g.chunk.plan.blob_start != offset || start < offset || start - offset >= g.chunk.mapped_length ||
        (i && start != offset) || offset > b.state.sealed_prefix_end || g.chunk.mapped_length > b.state.sealed_prefix_end - offset)
      return {KYTESTORE_CORRUPTION, "inconsistent sealed mapping"};
    start = offset + g.chunk.mapped_length;
    g.chunk.eligible_slots = ReplicaHealthPolicy::ReadableSlots(g);
    v.chunks.push_back(std::move(g.chunk));
  }
  if (count < rows.size()) {
    if (start != rows[count].first.index) return {KYTESTORE_CORRUPTION, "gap at mapping cursor"};
    v.next = MapCursor{b.state.blob, b.state.map_version, start};
  }
  if (!v.next && start < std::min(end, b.state.sealed_prefix_end))
    return {KYTESTORE_CORRUPTION, "missing sealed suffix"};
  return {};
}
Status Service::GetChunks(const Call& c, BlobId id, const ChunkRange& r, ReadView& out) {
  out = {};
  ReadView result;
  auto s = Transact(c, false, [&](Transaction& tx) {
    BlobRecord b;
    auto status = Load(tx, id, b);
    return status.ok() ? ReadMap(tx, b, r, result) : status;
  });
  if (s.ok() || s.code == KYTESTORE_OUT_OF_RANGE)
    out = std::move(result);
  return s;
}
Status Service::StatBlob(const Call& c, BlobId id, BlobState& out) {
  out = {};
  BlobState state;
  auto s = Transact(c, false, [&](Transaction& tx) {
    BlobRecord b;
    auto status = Load(tx, id, b);
    if (status.ok()) {
      state = b.state;
      if (b.active) {
        auto g = Group(tx, b.active);
        state.open_tail = OpenTail{g.chunk.plan, g.confirmed, g.chunk.uaw, ReplicaHealthPolicy::ReadableSlots(g)};
      }
    }
    return status;
  });
  if (s.ok())
    out = std::move(state);
  return s;
}
}  // namespace kyte::meta
