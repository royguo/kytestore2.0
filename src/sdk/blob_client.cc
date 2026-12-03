#include <algorithm>
#include <array>
#include <new>
#include <span>
#include <stdexcept>

#include "blob_directory.h"
#include "blob_handle.h"
#include "kyte/meta/blob_validation.h"
#include "kyte/root/membership.h"
#include "kytestore/c/io_limits.h"
#include "kytestore/system_util.h"

struct kytestore_blob_client {
  std::shared_ptr<kytestore::blob::BlobRuntime> runtime;  // Shared SDK runtime held by the public C client.
};
struct kytestore_blob_handle {
  std::shared_ptr<kytestore::blob::BlobHandleState> state;  // Live handle state, cleared after confirmed Close.
};

namespace kytestore::blob {
class BlobClient {
 public:
  static constexpr kytestore_blob_status_t Ok{KYTESTORE_OK, KYTESTORE_OK};
  static constexpr kytestore_blob_status_t Invalid{KYTESTORE_INVALID_ARGUMENT, KYTESTORE_OK};
  static constexpr kytestore_blob_status_t Closed{KYTESTORE_CLOSED, KYTESTORE_OK};

  template <class F>
  static kytestore_blob_status_t Guard(F&& fun) noexcept {
    try {
      return fun();
    } catch (const std::bad_alloc&) {
      return {KYTESTORE_OUT_OF_MEMORY, 0};
    } catch (const kyte::meta::StoreFailure& error) {
      return {error.status.code, error.status.cause_code};
    } catch (...) {
      return {KYTESTORE_INTERNAL, 0};
    }
  }
  static kytestore_blob_status_t Public(const Status& s) noexcept { return {s.code, s.cause_code}; }

  // Validate every borrowed interval before queue admission or touching any output. Only destinations must be
  // disjoint. Sorting their addresses leaves the descriptors and the caller's error ordering intact.
  static kytestore_blob_status_t ValidateRanges(const kytestore_blob_read_range_t* ranges, size_t count,
                                                size_t& bytes) {
    if (count > KYTESTORE_BLOB_MAX_READ_RANGES) return {KYTESTORE_REQUEST_TOO_LARGE, 0};
    if (!count) return Ok;
    const auto descriptors = reinterpret_cast<uintptr_t>(ranges);
    if (!ranges || count * sizeof(*ranges) > UINTPTR_MAX - descriptors) return Invalid;
    const auto end = descriptors + count * sizeof(*ranges);
    std::array<std::pair<uintptr_t, uintptr_t>, KYTESTORE_BLOB_MAX_READ_RANGES> destinations;
    size_t used = 0;
    for (const auto& range : std::span(ranges, count)) {
      if (range.length > KYTESTORE_IO_HARD_LIMIT - bytes) return {KYTESTORE_REQUEST_TOO_LARGE, 0};
      if (range.length > UINT64_MAX - range.offset) return {KYTESTORE_OFFSET_OVERFLOW, 0};
      if (!range.length) continue;
      const auto at = reinterpret_cast<uintptr_t>(range.buffer);
      if (!at || range.length > UINTPTR_MAX - at) return Invalid;
      const auto limit = at + range.length;
      if (at < end && descriptors < limit) return Invalid;
      destinations[used++] = {at, limit};
      bytes += range.length;
    }
    if (used > 1) {
      std::sort(destinations.begin(), destinations.begin() + used);
      for (size_t i = 1; i < used; ++i)
        if (destinations[i].first < destinations[i - 1].second) return Invalid;
    }
    return Ok;
  }

  static kytestore_blob_status_t Catalog(kytestore_blob_client_t* client, kyte::protocol::MetaCatalogWire::Op op,
                                         BlobCreateOptions options, BlobId& id) noexcept {
    try {
      const auto status = client->runtime->directory.Catalog(op, options, id);
      return {static_cast<kytestore_status_t>(status.code), static_cast<kytestore_status_t>(status.cause)};
    } catch (const std::bad_alloc&) {
      return {KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK};
    }
  }
  template <class Action>
  static kytestore_blob_status_t Metadata(kytestore_blob_client_t* client, BlobId id, Action&& action) {
    if (!client) return Closed;
    if (!kyte::meta::BlobValidation::ValidId(id)) return Invalid;
    if (!client->runtime->directory.Matches(id)) return {KYTESTORE_NAMESPACE_MISMATCH, KYTESTORE_OK};
    return Guard([&] { return Public(action(client->runtime->directory)); });
  }
};
}  // namespace kytestore::blob

using kyte::meta::BlobValidation;
using kytestore::blob::BlobClient;

kytestore_blob_status_t kytestore_blob_id_format(kytestore_blob_id_t id, char* text) {
  if (!text) return BlobClient::Invalid;
  if (!BlobValidation::ValidId(id)) {
    text[0] = '\0';
    return BlobClient::Invalid;
  }
  kytestore::SystemUtil::FormatStorageId(id.high, id.low, text);
  text[KYTESTORE_BLOB_ID_TEXT_SIZE] = '\0';
  return BlobClient::Ok;
}

kytestore_blob_status_t kytestore_blob_id_parse(kytestore_blob_string_view_t text, kytestore_blob_id_t* id) {
  if (!id) return BlobClient::Invalid;
  *id = {};
  kytestore_blob_id_t parsed{};
  if (!text.data || !kytestore::SystemUtil::ParseStorageId({text.data, text.size}, parsed.high, parsed.low) ||
      !BlobValidation::ValidId(parsed))
    return BlobClient::Invalid;
  *id = parsed;
  return BlobClient::Ok;
}

kytestore_blob_status_t kytestore_blob_client_init(kytestore_blob_sdk_options_t options,
                                                   kytestore_blob_client_t** client) {
  return kytestore_blob_client_init_with_io_options(options, {}, client);
}
kytestore_blob_status_t kytestore_blob_client_init_with_io_options(kytestore_blob_sdk_options_t options,
                                                                   kytestore_blob_io_options_t io,
                                                                   kytestore_blob_client_t** client) {
  if (io.connections_per_disk > 2) return BlobClient::Invalid;
  if (options.io_threads > KYTESTORE_BLOB_MAX_IO_THREADS ||
      options.max_inflight_rpcs > KYTESTORE_BLOB_MAX_INFLIGHT_RPCS)
    return BlobClient::Invalid;
  auto endpoints = options.rootserver_endpoints;
  if (!client || *client || !endpoints.data || !endpoints.size) return BlobClient::Invalid;
  try {
    std::vector<kytestore::ChunkServerEndpoint> parsed;
    if (!kyte::root::MembershipPolicy::ParseEndpoints({endpoints.data, endpoints.size}, parsed).ok())
      return BlobClient::Invalid;
    *client = new kytestore_blob_client{std::make_shared<kytestore::blob::BlobRuntime>(std::move(parsed), options, io)};
    return BlobClient::Ok;
  } catch (const std::length_error&) {
    return {KYTESTORE_LENGTH_OVERFLOW, KYTESTORE_OK};
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK};
  }
}

kytestore_blob_status_t kytestore_blob_metrics_text(kytestore_blob_client_t* client, char* output, size_t capacity,
                                                    size_t* required) {
  if (required) *required = 0;
  if (!client) return BlobClient::Closed;
  if (!required || (!output && capacity)) return BlobClient::Invalid;
  return BlobClient::Guard([&] {
    const auto text = client->runtime->metrics.OpenMetrics(client->runtime->memory, client->runtime->disks.Stats());
    *required = text.size() + 1;
    if (output) {
      if (capacity < *required) return BlobClient::Invalid;
      std::memcpy(output, text.c_str(), *required);
    }
    return BlobClient::Ok;
  });
}
void kytestore_blob_client_release(kytestore_blob_client_t* client) { delete client; }
void kytestore_blob_handle_release(kytestore_blob_handle_t* handle) { delete handle; }

kytestore_blob_status_t kytestore_blob_create(kytestore_blob_client_t* client, kytestore_blob_create_options_t options,
                                              kytestore_blob_id_t* id) {
  if (!id) return BlobClient::Invalid;
  *id = {};
  if (!client) return BlobClient::Closed;
  const auto code = BlobValidation::ValidateCreate(options);
  if (code != KYTESTORE_OK) return {code, KYTESTORE_OK};
  return BlobClient::Catalog(client, kyte::protocol::MetaCatalogWire::Op::Create,
                             {options.capacity_bytes,
                              static_cast<kytestore::ReplicaType>(options.replica_type),
                              {options.blob_name.data, options.blob_name.size},
                              options.ec,
                              options.replica_count,
                              options.expected_blob_size_bytes},
                             *id);
}

kytestore_blob_status_t kytestore_blob_lookup_id(kytestore_blob_client_t* client,
                                                 kytestore_blob_string_view_t blob_name, kytestore_blob_id_t* id) {
  if (!id) return BlobClient::Invalid;
  *id = {};
  if (!client) return BlobClient::Closed;
  if (!BlobValidation::ValidName(blob_name)) return BlobClient::Invalid;
  return BlobClient::Catalog(client, kyte::protocol::MetaCatalogWire::Op::Lookup,
                             {0, {}, {blob_name.data, blob_name.size}}, *id);
}

kytestore_blob_status_t kytestore_blob_rename(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                              kytestore_blob_string_view_t old_name,
                                              kytestore_blob_string_view_t new_name) {
  return kytestore_blob_rename_with_mode(client, id, old_name, new_name, KYTESTORE_BLOB_RENAME_NO_REPLACE);
}

kytestore_blob_status_t kytestore_blob_rename_with_mode(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                        kytestore_blob_string_view_t old_name,
                                                        kytestore_blob_string_view_t new_name, uint32_t mode) {
  const auto policy = static_cast<kytestore::RenameMode>(mode);
  if (!BlobValidation::ValidRenameMode(policy) || !BlobValidation::ValidName(old_name) ||
      !BlobValidation::ValidName(new_name))
    return BlobClient::Invalid;
  return BlobClient::Metadata(client, id, [&](auto& directory) {
    return directory.Rename(id, {old_name.data, old_name.size}, {new_name.data, new_name.size}, policy);
  });
}

kytestore_blob_status_t kytestore_blob_hard_link(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                 kytestore_blob_string_view_t new_name) {
  if (!BlobValidation::ValidName(new_name)) return BlobClient::Invalid;
  return BlobClient::Metadata(client, id, [&](auto& directory) {
    std::monostate result;
    kyte::meta::OperationId operation{};
    return directory.RequestWhenReady(operation, kyte::protocol::MetaIoWire::Op::HardLink, id, result, id,
                                      std::string_view(new_name.data, new_name.size));
  });
}

kytestore_blob_status_t kytestore_blob_unlink(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                              kytestore_blob_string_view_t name) {
  if (!BlobValidation::ValidName(name)) return BlobClient::Invalid;
  return BlobClient::Metadata(
      client, id, [&](auto& directory) { return directory.Remove(id, std::string_view(name.data, name.size)); });
}

kytestore_blob_status_t kytestore_blob_list_names(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                  kytestore_blob_string_view_t after_name, uint32_t limit,
                                                  kytestore_blob_name_entry_t* names, uint32_t* count,
                                                  uint8_t* has_more) {
  if (count) *count = 0;
  if (has_more) *has_more = 0;
  if (!count || !has_more || !names || !limit || limit > KYTESTORE_BLOB_NAME_PAGE_MAX ||
      (after_name.size && !BlobValidation::ValidName(after_name)))
    return BlobClient::Invalid;
  return BlobClient::Metadata(client, id, [&](auto& directory) -> kytestore::Status {
    const auto cursor = after_name.size ? std::string_view(after_name.data, after_name.size) : std::string_view{};
    kytestore::BlobNamePage page;
    kytestore::memory::InstanceBudget::Lease retained(client->runtime->memory);
    auto s =
        directory.RequestRetained(retained, kyte::protocol::MetaIoWire::Op::ListNames, id, page, id, cursor, limit);
    if (!s.ok()) return s;
    if (page.names.size() > limit || (page.has_more && page.names.size() != limit) ||
        (!page.names.empty() && page.names.front() <= cursor))
      return {KYTESTORE_PROTOCOL_ERROR, "invalid Blob name page"};
    for (size_t i = 0; i < page.names.size(); ++i) {
      const auto& name = page.names[i];
      std::memcpy(names[i].data, name.c_str(), name.size() + 1);
      names[i].size = static_cast<uint16_t>(name.size());
    }
    *count = static_cast<uint32_t>(page.names.size());
    *has_more = page.has_more;
    return {};
  });
}

kytestore_blob_status_t kytestore_blob_list(kytestore_blob_client_t* client, kytestore_blob_string_view_t prefix,
                                            kytestore_blob_string_view_t after, uint32_t limit,
                                            kytestore_blob_binding_t* entries, uint32_t* count, uint8_t* more) {
  if (count) *count = 0;
  if (more) *more = 0;
  if (!count || !more || !entries || (!prefix.data && prefix.size) || (!after.data && after.size))
    return BlobClient::Invalid;
  const std::string_view p(prefix.data ? prefix.data : "", prefix.size),
      cursor(after.data ? after.data : "", after.size);
  if (!BlobValidation::ValidListing(p, cursor, limit)) return BlobClient::Invalid;
  if (!client) return BlobClient::Closed;
  return BlobClient::Guard([&]() -> kytestore_blob_status_t {
    kytestore::BlobListPage page;
    kytestore::memory::InstanceBudget::Lease retained(client->runtime->memory);
    auto& directory = client->runtime->directory;
    auto s = directory.RequestRetained(retained, kyte::protocol::MetaIoWire::Op::ListBlobs, {}, page, p, cursor, limit);
    if (!s.ok()) return BlobClient::Public(s);
    if (page.entries.size() > limit || (page.has_more && page.entries.size() != limit))
      return {KYTESTORE_PROTOCOL_ERROR, 0};
    for (const auto& e : page.entries)
      if (!e.name.starts_with(p) || e.name <= cursor || !directory.Matches(e.id)) return {KYTESTORE_PROTOCOL_ERROR, 0};
    for (size_t i = 0; i < page.entries.size(); ++i) {
      const auto& e = page.entries[i];
      entries[i].id = e.id;
      entries[i].name.size = static_cast<uint16_t>(e.name.size());
      std::memcpy(entries[i].name.data, e.name.c_str(), e.name.size() + 1);
    }
    *count = static_cast<uint32_t>(page.entries.size());
    *more = page.has_more;
    return BlobClient::Ok;
  });
}

kytestore_blob_status_t kytestore_blob_open(kytestore_blob_client_t* client, kytestore_blob_id_t id, uint32_t mode,
                                            kytestore_blob_handle_t** output) {
  if (!output || *output || (mode != KYTESTORE_BLOB_READ_ONLY && mode != KYTESTORE_BLOB_APPEND))
    return BlobClient::Invalid;
  if (!client) return BlobClient::Closed;
  if (!BlobValidation::ValidId(id)) return BlobClient::Invalid;
  return BlobClient::Guard([&] {
    kytestore::memory::InstanceBudget::Lease charge(client->runtime->memory);
    charge.Grow(sizeof(kytestore::blob::BlobHandleState) + sizeof(kytestore::blob::BlobWriterLease) + 4096);
    auto h = std::make_unique<kytestore_blob_handle>();
    h->state = std::make_shared<kytestore::blob::BlobHandleState>(client->runtime, id, mode == KYTESTORE_BLOB_APPEND,
                                                                  std::move(charge));
    auto s = h->state->Open();
    if (s.ok()) *output = h.release();
    // Admission of the local handle is definite. Preserve uncertainty about a
    // remote writer session if its successful reply could not fit locally.
    if (s.code == KYTESTORE_OUTCOME_UNKNOWN && s.cause_code == KYTESTORE_OUT_OF_MEMORY)
      return kytestore_blob_status_t{KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OUTCOME_UNKNOWN};
    return BlobClient::Public(s);
  });
}

kytestore_blob_status_t kytestore_blob_stat(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                            kytestore_blob_stat_t* stat) {
  if (!stat) return BlobClient::Invalid;
  *stat = {};
  if (!client) return BlobClient::Closed;
  if (!BlobValidation::ValidId(id)) return BlobClient::Invalid;
  return BlobClient::Guard([&] {
    kyte::meta::BlobState v;
    auto s = client->runtime->directory.Request(kyte::protocol::MetaIoWire::Op::Stat, id, v, id);
    if (s.ok())
      *stat = {v.capacity_bytes,
               v.sealed_prefix_end + (v.open_tail ? v.open_tail->checkin_length : 0),
               v.first_valid_offset,
               v.link_count,
               static_cast<uint16_t>(v.replica_type),
               v.ec,
               v.replica_count};
    return BlobClient::Public(s);
  });
}

kytestore_blob_status_t kytestore_blob_truncate(kytestore_blob_client_t* client, kytestore_blob_id_t id, uint64_t end) {
  return BlobClient::Metadata(client, id, [&](auto&) -> kytestore::Status {
    if (auto handle = client->runtime->sessions.Find(id)) {
      auto status =
          handle->Submit({.offset = end, .resize = kytestore::blob::BlobHandleState::Operation::Resize::Tail}, {});
      if (status.code != KYTESTORE_CLOSED) return {status.code, {}, status.cause_code};
      // A concurrent Close may already have retired this handle. Resolve the Blob by ID against MS.
    }
    return client->runtime->Truncate(id, end);
  });
}

kytestore_blob_status_t kytestore_blob_ftruncate(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                 uint64_t before, uint64_t* first_valid_offset) {
  if (!first_valid_offset) return BlobClient::Invalid;
  *first_valid_offset = 0;
  return BlobClient::Metadata(client, id, [&](auto& directory) -> kytestore::Status {
    using namespace kytestore::blob;
    BlobDeadline scope(BlobDeadline::Current().Capped(directory.TimeoutUs()));
    auto s = client->runtime->FTruncate(id, before, *first_valid_offset);
    if (s.code != KYTESTORE_OUT_OF_RANGE) return s;
    if (auto handle = client->runtime->sessions.Find(id)) {
      // The owner's acknowledged tail may not have reached MS yet. Only that owner can supply its receipts.
      auto status =
          handle->Submit({.offset = before, .resize = BlobHandleState::Operation::Resize::PublishForFront}, {});
      if (status.code == KYTESTORE_OK) return client->runtime->FTruncate(id, before, *first_valid_offset);
      if (status.code != KYTESTORE_CLOSED) return {status.code, {}, status.cause_code};
    }
    return s;
  });
}

kytestore_blob_status_t kytestore_blob_delete(kytestore_blob_client_t* client, kytestore_blob_id_t id) {
  return BlobClient::Metadata(client, id, [&](auto& directory) { return directory.Remove(id, std::nullopt); });
}

kytestore_blob_status_t kytestore_blob_append(kytestore_blob_handle_t* handle, const void* data, size_t length,
                                              kytestore_blob_append_result_t* result,
                                              kytestore_blob_completion_t completion) {
  return kytestore_blob_append_with_timeout(handle, data, length, result, 0, completion);
}
kytestore_blob_status_t kytestore_blob_append_with_timeout(kytestore_blob_handle_t* handle, const void* data,
                                                           size_t length, kytestore_blob_append_result_t* result,
                                                           uint32_t timeout_ms,
                                                           kytestore_blob_completion_t completion) {
  if (!result) return BlobClient::Invalid;
  *result = {UINT64_MAX, 0};
  if (!handle) return BlobClient::Closed;
  if (length && !data) return BlobClient::Invalid;
  if (length > KYTESTORE_IO_HARD_LIMIT) return {KYTESTORE_REQUEST_TOO_LARGE, KYTESTORE_OK};
  return BlobClient::Guard([&] {
    auto state = std::atomic_load(&handle->state);
    if (!state) return BlobClient::Closed;
    return state->Submit({length ? static_cast<const char*>(data) : "", nullptr, result, nullptr, 0, length},
                         completion, timeout_ms);
  });
}

kytestore_blob_status_t kytestore_blob_pread(kytestore_blob_handle_t* handle, uint64_t offset, void* buffer,
                                             size_t length, size_t* bytes_read,
                                             kytestore_blob_completion_t completion) {
  return kytestore_blob_pread_with_timeout(handle, offset, buffer, length, bytes_read, 0, completion);
}
kytestore_blob_status_t kytestore_blob_pread_with_timeout(kytestore_blob_handle_t* handle, uint64_t offset,
                                                          void* buffer, size_t length, size_t* bytes_read,
                                                          uint32_t timeout_ms, kytestore_blob_completion_t completion) {
  if (!bytes_read) return BlobClient::Invalid;
  *bytes_read = 0;
  if (!handle) return BlobClient::Closed;
  if (length && !buffer) return BlobClient::Invalid;
  if (length > KYTESTORE_IO_HARD_LIMIT) return {KYTESTORE_REQUEST_TOO_LARGE, KYTESTORE_OK};
  if (length > UINT64_MAX - offset) return {KYTESTORE_OFFSET_OVERFLOW, KYTESTORE_OK};
  return BlobClient::Guard([&] {
    auto state = std::atomic_load(&handle->state);
    if (!state) return BlobClient::Closed;
    return state->Submit({nullptr, static_cast<char*>(buffer), nullptr, bytes_read, offset, length}, completion,
                         timeout_ms);
  });
}

kytestore_blob_status_t kytestore_blob_multipread(kytestore_blob_handle_t* handle, kytestore_blob_read_range_t* ranges,
                                                  size_t count, kytestore_blob_completion_t completion) {
  return kytestore_blob_multipread_with_timeout(handle, ranges, count, 0, completion);
}
kytestore_blob_status_t kytestore_blob_multipread_with_timeout(kytestore_blob_handle_t* handle,
                                                               kytestore_blob_read_range_t* ranges, size_t count,
                                                               uint32_t timeout_ms,
                                                               kytestore_blob_completion_t completion) {
  if (!handle) return BlobClient::Closed;
  kytestore::blob::BlobHandleState::Operation op;
  auto status = BlobClient::ValidateRanges(ranges, count, op.bytes);
  if (status.code) return status;
  op.ranges.emplace(ranges, count);
  return BlobClient::Guard([&] {
    auto state = std::atomic_load(&handle->state);
    return state ? state->Submit(op, completion, timeout_ms) : BlobClient::Closed;
  });
}

kytestore_blob_status_t kytestore_blob_sync(kytestore_blob_handle_t* handle, uint64_t* published_end) {
  if (!published_end) return BlobClient::Invalid;
  *published_end = 0;
  if (!handle) return BlobClient::Closed;
  return BlobClient::Guard([&] {
    auto state = std::atomic_load(&handle->state);
    if (!state) return BlobClient::Closed;
    kytestore::blob::BlobHandleState::Operation op;
    op.published_end = published_end;
    return state->Submit(op, {});
  });
}

kytestore_blob_status_t kytestore_blob_close(kytestore_blob_handle_t* handle) {
  if (!handle) return BlobClient::Ok;
  return BlobClient::Guard([&] {
    auto state = std::atomic_load(&handle->state);
    if (!state) return BlobClient::Ok;
    const auto status = state->Close();
    if (status.ok()) std::atomic_store(&handle->state, decltype(state){});
    return BlobClient::Public(status);
  });
}
