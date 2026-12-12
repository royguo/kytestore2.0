#include <algorithm>
#include <array>
#include <cstring>
#include <optional>

#include "blob_executor.h"

namespace kytestore::blob {
using kyte::meta::BlobValidation;

Status BlobDirectory::ListBindings(uint16_t ns, std::string_view prefix, std::string_view after, uint32_t limit,
                                   BlobListPage& page, Lease& retained) {
  auto s = RequestRetained(retained, Wire::Op::ListBlobs, {}, page, prefix, after, limit, ns);
  if (!s.ok()) return s;
  // The wire reader checks names and strict ordering. Validate the entire page against the request
  // before exposing a single entry to a caller or admitting any unlink.
  if (page.entries.size() > limit || (page.has_more && page.entries.size() != limit))
    return {KYTESTORE_PROTOCOL_ERROR, {}};
  for (const auto& e : page.entries) {
    if (!e.name.starts_with(prefix) || e.name <= after || !Matches(e.id) || !BlobValidation::InNamespace(e.id, ns))
      return {KYTESTORE_PROTOCOL_ERROR, {}};
  }
  return {};
}

static Status UnlinkBinding(BlobDirectory& directory, uint16_t ns, const BlobBinding& binding) {
  auto s = directory.Remove(binding.id, binding.name);
  if (s.code != KYTESTORE_NOT_FOUND && s.code != KYTESTORE_CONFLICT) return s;

  // A missing alias on a still-live Blob gives Conflict. Removal of its last alias can give NotFound
  // even after another writer reused the name. Never retry a removal against the replacement ID.
  BlobCreateOptions lookup;
  lookup.namespace_id = ns;
  lookup.blob_name = binding.name;
  BlobId current{};
  const auto check = directory.Catalog(kyte::protocol::MetaCatalogWire::Op::Lookup, lookup, current);
  if (check.ok()) return {KYTESTORE_CONFLICT, {}};
  return {static_cast<kytestore_status_t>(check.code), {}, static_cast<kytestore_status_t>(check.cause)};
}

static void SetCursor(kytestore_blob_name_entry_t& cursor, std::string_view name) {
  cursor.size = static_cast<uint16_t>(name.size());
  if (!name.empty()) std::memcpy(cursor.data, name.data(), name.size());
  cursor.data[name.size()] = 0;
}

static Status UnlinkPage(const std::shared_ptr<BlobRuntime>& runtime, uint16_t ns, const BlobListPage& page,
                         uint32_t concurrency, kytestore_blob_unlink_result_t& out) {
  // Group aliases of one Blob on one worker. Independent Blobs can progress concurrently without
  // racing each other on the same link count. Only the coordinator advances the ordered cursor.
  const size_t workers = std::min<size_t>(concurrency, page.entries.size());
  std::array<std::optional<kytestore_blob_status_t>, KYTESTORE_BLOB_NAME_PAGE_MAX> results;
  auto dispatch = BlobExecutor::Parallel(runtime, workers, [&](size_t worker) -> Status {
    for (size_t i = 0; i < page.entries.size(); ++i) {
      const auto& entry = page.entries[i];
      if (entry.id.low % workers != worker) continue;
      if (BlobDeadline::Current().Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, {}};
      // Parallel can run a single lane inline. Preserve earlier successes even on allocation failure.
      try {
        const auto s = UnlinkBinding(runtime->directory, ns, entry);
        results[i] = {s.code, s.cause_code};
      } catch (const std::bad_alloc&) {
        return {KYTESTORE_OUT_OF_MEMORY, {}};
      } catch (...) {
        return {KYTESTORE_INTERNAL, {}};
      }
    }
    return {};
  });

  // An unstarted lane must never be counted as a successful deletion.
  const kytestore_blob_status_t skipped{dispatch.ok() ? KYTESTORE_INTERNAL : dispatch.code, dispatch.cause_code};
  Status first;
  for (size_t i = 0; i < page.entries.size(); ++i) {
    const auto s = results[i].value_or(skipped);
    if (s.code == KYTESTORE_OK) {
      ++out.unlinked;
    } else if (s.code == KYTESTORE_NOT_FOUND) {
      ++out.missing;
    } else {
      ++out.failed;
      if (first.ok() || s.code == KYTESTORE_OUTCOME_UNKNOWN) first = {s.code, {}, s.cause_code};
    }
    if (first.ok()) SetCursor(out.next_after, page.entries[i].name);
  }
  return first;
}

Status BlobRuntime::UnlinkByPrefix(uint16_t ns, std::string_view prefix, const kytestore_blob_unlink_options_t& options,
                                   kytestore_blob_unlink_result_t& out) {
  const auto self = shared_from_this();
  const auto deadline = BlobDeadline::Current().Capped(directory.TimeoutUs());
  BlobDeadline scope(deadline);
  out.has_more = 1;
  if (options.after_name.size) SetCursor(out.next_after, {options.after_name.data, options.after_name.size});
  // A page callback can change or free the caller's original prefix while the scan is in progress.
  const std::string target(prefix);
  for (uint32_t pages = 0; !options.max_pages || pages < options.max_pages; ++pages) {
    if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, {}};
    BlobDirectory::Lease retained(memory);
    BlobListPage page;
    const std::string_view after(out.next_after.data, out.next_after.size);
    auto s = directory.ListBindings(ns, target, after, options.page_size, page, retained);
    if (!s.ok()) return s;
    if (!page.entries.empty()) {
      // Revalidate caller-owned authority after listing. No worker for this page has started yet.
      if (options.check_page) {
        const auto check = options.check_page(options.context);
        if (check.code) return {check.code, {}, check.cause_code};
      }
      if (deadline.Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, {}};
      s = UnlinkPage(self, ns, page, options.concurrency, out);
      if (!s.ok()) return s;
    }
    if (!page.has_more) {
      out.has_more = 0;
      SetCursor(out.next_after, {});
      break;
    }
  }
  return {};
}
}  // namespace kytestore::blob
