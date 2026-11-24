#include "blob_completion.h"
#include "kyte/root/membership.h"
#include "kytestore/c/io_limits.h"
#include "kytestore/system_util.h"
#include <charconv>
#include <cstring>
#include <new>
#include <stdexcept>

struct kytestore_blob_client {
  std::vector<kytestore::ChunkServerEndpoint> metaserver_endpoints;
  uint32_t request_timeout_ms;
};
struct kytestore_blob_handle {};

namespace kytestore::blob {
class BlobClient {
 public:
  static constexpr kytestore_blob_status_t Ok{KYTESTORE_OK, KYTESTORE_OK};
  static constexpr kytestore_blob_status_t Invalid{KYTESTORE_INVALID_ARGUMENT, KYTESTORE_OK};
  static constexpr kytestore_blob_status_t Closed{KYTESTORE_CLOSED, KYTESTORE_OK};
  static constexpr kytestore_blob_status_t Unsupported{KYTESTORE_UNSUPPORTED, KYTESTORE_OK};

  static bool ValidName(kytestore_blob_string_view_t name) noexcept {
    return name.data && name.size && name.size <= KYTESTORE_BLOB_NAME_MAX_BYTES &&
           !std::memchr(name.data, '\0', name.size);
  }
  static bool ValidId(kytestore_blob_id_t id) noexcept { return id.high && id.low; }

  static kytestore_blob_status_t Finish(kytestore_blob_completion_t completion, kytestore_status_t final_code) {
    return CompletionWait::Run(completion, [final_code](kytestore_blob_completion_t notify) {
      notify.done(notify.context, {final_code, KYTESTORE_OK});
      return Ok;
    });
  }

  static kytestore_blob_status_t Metadata(kytestore_blob_client_t* client, kytestore_blob_id_t id) {
    if (!client) return Closed;
    if (!ValidId(id)) return Invalid;
    return Unsupported;
  }
};
}  // namespace kytestore::blob

using kytestore::blob::BlobClient;

kytestore_blob_status_t kytestore_blob_id_format(kytestore_blob_id_t id, char* text) {
  if (!text) return BlobClient::Invalid;
  if (!BlobClient::ValidId(id)) {
    text[0] = '\0';
    return BlobClient::Invalid;
  }
  constexpr char digits[] = "0123456789abcdef";
  char* cursor = text + KYTESTORE_BLOB_ID_TEXT_SIZE;
  *cursor = '\0';
  for (uint64_t word : {id.low, id.high}) {
    for (size_t i = 0; i < KYTESTORE_BLOB_ID_TEXT_SIZE / 2; ++i) {
      *--cursor = digits[word & 15];
      word >>= 4;
    }
  }
  return BlobClient::Ok;
}

kytestore_blob_status_t kytestore_blob_id_parse(kytestore_blob_string_view_t text, kytestore_blob_id_t* id) {
  if (!id) return BlobClient::Invalid;
  *id = {};
  if (!text.data || !kytestore::SystemUtil::ValidStorageId({text.data, text.size})) return BlobClient::Invalid;
  const char* mid = text.data + KYTESTORE_BLOB_ID_TEXT_SIZE / 2;
  kytestore_blob_id_t parsed{};
  // Each validated half has exactly 16 hex digits and fits in uint64_t.
  std::from_chars(text.data, mid, parsed.high, 16);
  std::from_chars(mid, text.data + text.size, parsed.low, 16);
  if (!BlobClient::ValidId(parsed)) return BlobClient::Invalid;
  *id = parsed;
  return BlobClient::Ok;
}

kytestore_blob_status_t kytestore_blob_client_init(kytestore_blob_sdk_options_t options, kytestore_blob_client_t** client) {
  auto endpoints = options.metaserver_endpoints;
  if (!client || *client || !endpoints.data || !endpoints.size) return BlobClient::Invalid;
  try {
    std::vector<kytestore::ChunkServerEndpoint> parsed;
    if (!kyte::root::MembershipPolicy::ParseEndpoints({endpoints.data, endpoints.size}, parsed).ok())
      return BlobClient::Invalid;
    const uint32_t timeout = options.request_timeout_ms ? options.request_timeout_ms : uint32_t{KYTESTORE_BLOB_DEFAULT_TIMEOUT_MS};
    *client = new kytestore_blob_client{std::move(parsed), timeout};
    return BlobClient::Ok;
  } catch (const std::length_error&) {
    return {KYTESTORE_LENGTH_OVERFLOW, KYTESTORE_OK};
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, KYTESTORE_OK};
  }
}

void kytestore_blob_client_release(kytestore_blob_client_t* client) { delete client; }
void kytestore_blob_handle_release(kytestore_blob_handle_t* handle) { delete handle; }

kytestore_blob_status_t kytestore_blob_create(kytestore_blob_client_t* client, kytestore_blob_create_options_t options,
    kytestore_blob_id_t* id) {
  if (!id) return BlobClient::Invalid;
  *id = {};
  if (!client) return BlobClient::Closed;
  if (!BlobClient::ValidName(options.blob_name)) return BlobClient::Invalid;
  if (!options.capacity_bytes || (options.replica_type != KYTESTORE_REPLICA_1 &&
      options.replica_type != KYTESTORE_REPLICA_3 && options.replica_type != KYTESTORE_EC_6_3)) return BlobClient::Invalid;
  return BlobClient::Unsupported;
}

kytestore_blob_status_t kytestore_blob_lookup_id(kytestore_blob_client_t* client, kytestore_blob_string_view_t blob_name,
    kytestore_blob_id_t* id) {
  if (!id) return BlobClient::Invalid;
  *id = {};
  if (!client) return BlobClient::Closed;
  if (!BlobClient::ValidName(blob_name)) return BlobClient::Invalid;
  return BlobClient::Unsupported;
}

kytestore_blob_status_t kytestore_blob_rename(kytestore_blob_client_t* client, kytestore_blob_id_t id,
    kytestore_blob_string_view_t old_name, kytestore_blob_string_view_t new_name) {
  if (!BlobClient::ValidName(old_name) || !BlobClient::ValidName(new_name)) {
    return BlobClient::Invalid;
  }
  return BlobClient::Metadata(client, id);
}

kytestore_blob_status_t kytestore_blob_hard_link(kytestore_blob_client_t* client, kytestore_blob_id_t id,
    kytestore_blob_string_view_t new_name) {
  if (!BlobClient::ValidName(new_name)) return BlobClient::Invalid;
  return BlobClient::Metadata(client, id);
}

kytestore_blob_status_t kytestore_blob_unlink(kytestore_blob_client_t* client, kytestore_blob_id_t id,
    kytestore_blob_string_view_t name) {
  if (!BlobClient::ValidName(name)) return BlobClient::Invalid;
  return BlobClient::Metadata(client, id);
}

kytestore_blob_status_t kytestore_blob_list_names(kytestore_blob_client_t* client, kytestore_blob_id_t id,
    kytestore_blob_string_view_t after_name, uint32_t limit, kytestore_blob_name_entry_t* names,
    uint32_t* count, uint8_t* has_more) {
  if (count) *count = 0;
  if (has_more) *has_more = 0;
  if (!count || !has_more || !names || !limit || limit > KYTESTORE_BLOB_NAME_PAGE_MAX ||
      (after_name.size && !BlobClient::ValidName(after_name))) return BlobClient::Invalid;
  return BlobClient::Metadata(client, id);
}

kytestore_blob_status_t kytestore_blob_open(kytestore_blob_client_t* client, kytestore_blob_id_t id,
    uint32_t mode, kytestore_blob_handle_t** output) {
  if (!output || *output || (mode != KYTESTORE_BLOB_READ_ONLY && mode != KYTESTORE_BLOB_APPEND)) return BlobClient::Invalid;
  return BlobClient::Metadata(client, id);
}

kytestore_blob_status_t kytestore_blob_stat(kytestore_blob_client_t* client, kytestore_blob_id_t id,
    kytestore_blob_stat_t* stat) {
  if (!stat) return BlobClient::Invalid;
  *stat = {};
  return BlobClient::Metadata(client, id);
}

kytestore_blob_status_t kytestore_blob_truncate(kytestore_blob_client_t* client, kytestore_blob_id_t id, uint64_t) {
  // Only the metadata service can compare the target length with the authoritative EOF.
  return BlobClient::Metadata(client, id);
}

kytestore_blob_status_t kytestore_blob_ftruncate(kytestore_blob_client_t* client, kytestore_blob_id_t id,
    uint64_t, uint64_t* first_valid_offset) {
  if (!first_valid_offset) return BlobClient::Invalid;
  *first_valid_offset = 0;
  return BlobClient::Metadata(client, id);
}

kytestore_blob_status_t kytestore_blob_delete(kytestore_blob_client_t* client, kytestore_blob_id_t id) {
  return BlobClient::Metadata(client, id);
}

kytestore_blob_status_t kytestore_blob_append(kytestore_blob_handle_t* handle, const void* data, size_t length,
    kytestore_blob_append_result_t* result, kytestore_blob_completion_t completion) {
  if (!result) return BlobClient::Invalid;
  *result = {UINT64_MAX, 0};
  if (!handle) return BlobClient::Closed;
  if (length && !data) return BlobClient::Invalid;
  if (length > KYTESTORE_IO_HARD_LIMIT) return {KYTESTORE_REQUEST_TOO_LARGE, KYTESTORE_OK};
  return BlobClient::Finish(completion, KYTESTORE_UNSUPPORTED);
}

kytestore_blob_status_t kytestore_blob_pread(kytestore_blob_handle_t* handle, uint64_t offset, void* buffer,
    size_t length, size_t* bytes_read, kytestore_blob_completion_t completion) {
  if (!bytes_read) return BlobClient::Invalid;
  *bytes_read = 0;
  if (!handle) return BlobClient::Closed;
  if (length && !buffer) return BlobClient::Invalid;
  if (length > KYTESTORE_IO_HARD_LIMIT) return {KYTESTORE_REQUEST_TOO_LARGE, KYTESTORE_OK};
  if (length > UINT64_MAX - offset) return {KYTESTORE_OFFSET_OVERFLOW, KYTESTORE_OK};
  return BlobClient::Finish(completion, KYTESTORE_UNSUPPORTED);
}

kytestore_blob_status_t kytestore_blob_sync(kytestore_blob_handle_t* handle, uint64_t* synced_end) {
  if (!synced_end) return BlobClient::Invalid;
  *synced_end = 0;
  return handle ? BlobClient::Unsupported : BlobClient::Closed;
}

kytestore_blob_status_t kytestore_blob_close(kytestore_blob_handle_t* handle) {
  return handle ? BlobClient::Unsupported : BlobClient::Ok;
}
