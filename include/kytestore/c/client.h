#ifndef KYTESTORE_C_CLIENT_H
#define KYTESTORE_C_CLIENT_H

#include <stdint.h>

#include "kytestore/c/client_metrics.h"
#include "kytestore/c/io_limits.h"
#include "kytestore/c/status.h"
#include "kytestore/replica_type.h"

#if defined(__GNUC__) || defined(__clang__)
#define KYTESTORE_CLIENT_API __attribute__((visibility("default")))
#else
#define KYTESTORE_CLIENT_API
#endif

#ifdef __cplusplus
extern "C" {
#endif

#define KYTESTORE_CLIENT_ABI_VERSION 7u
typedef struct kytestore_client kytestore_client_t;

// Trace settings for synchronous SDK calls on the current caller thread.
// A nonzero ID and force_log emit one stage summary regardless of elapsed time.
// With force_log cleared, a zero threshold only correlates ordinary log events.
typedef struct kytestore_trace_options {
  uint64_t trace_id, max_timeout_ms, force_log;
} kytestore_trace_options_t;
KYTESTORE_CLIENT_API kytestore_trace_options_t kytestore_client_exchange_trace(kytestore_trace_options_t options);
// Scope a native caller's disk operations to an outer CLOCK_MONOTONIC deadline
// in microseconds. Zero restores the configured per-request timeout.
KYTESTORE_CLIENT_API uint64_t kytestore_client_exchange_deadline(uint64_t monotonic_us);

// Fixed v1 layout, caller-owned, optional on every call. Messages are truncated
// to 255 bytes and NUL-terminated; no cross-library allocation/free is required.
typedef struct kytestore_error {
  char message[252];
  uint32_t cause_code;  // Underlying status of an uncertain operation, or KYTESTORE_OK.
} kytestore_error_t;
typedef struct kytestore_target_endpoint {
  char ip[16];
  uint16_t port;
} kytestore_target_endpoint_t;
// Called on the Client IO owner. The resolver must honor timeout_us and keep the
// requested node/disk fixed. Its context must remain valid through Client shutdown.
typedef kytestore_status_t (*kytestore_resolve_target_fn)(void* context, const char* node_id, const char* disk_id,
                                                          uint64_t timeout_us, kytestore_target_endpoint_t* endpoint,
                                                          kytestore_error_t* error);
// Configuration borrowed by the standard RS resolver for the lifetime of a bound Chunk Client.
typedef struct {
  const char* rootserver_seeds;
  uint64_t namespace_id;
} kytestore_resolver_config_t;
KYTESTORE_CLIENT_API kytestore_status_t kytestore_client_resolve_disk(void*, const char*, const char*, uint64_t,
                                                                      kytestore_target_endpoint_t*, kytestore_error_t*);
typedef struct kytestore_client_options {
  uint32_t struct_size;
  uint32_t abi_version;
  const char* host;  // Numeric IPv4; copied by open. Default: 127.0.0.1.
  uint16_t port;
  uint16_t reserved;               // Must be zero.
  uint32_t max_inflight_requests;  // Includes the executing request and queue.
  uint64_t timeout_us;
  uint64_t max_inflight_bytes;  // Conservative reservations, not an RSS limit.
} kytestore_client_options_t;

// Current extended options. Initialize with options_v2_init; old layouts are rejected.
typedef struct kytestore_client_options_v2 {
  kytestore_client_options_t base;
  uint32_t max_connections;       // 1..64 Photon channels on one internal OS owner.
  uint32_t max_append_batch;      // 1..64 adjacent appends per batch. A request above 4 MiB travels alone.
  uint64_t metrics_sample_every;  // 0: counters only; 1: all timing; N: probability 1/N, <=1000000.
} kytestore_client_options_v2_t;

typedef struct kytestore_client_target_options {
  const char* expect_node_id;
  const char* expect_disk_id;
  uint32_t target_refresh_failures;
  kytestore_resolve_target_fn resolve_target;
  void* resolve_context;
} kytestore_client_target_options_t;

enum {
  KYTESTORE_CHUNK_WRITABLE = 0,
  KYTESTORE_CHUNK_SEALED_STATE = 1,
  KYTESTORE_CHUNK_BROKEN_READONLY = 2,
  KYTESTORE_CHUNK_LOGICAL_DELETED = 3,
  KYTESTORE_CHUNK_BROKEN_NOT_AVAILABLE = 4,
  KYTESTORE_CHUNK_FROZEN_STATE = 5,
  KYTESTORE_CHUNK_STATE_COUNT = 6
};
enum { KYTESTORE_PHASE_UNSEALED, KYTESTORE_PHASE_SEALED, KYTESTORE_PHASE_LOGICAL_DELETED, KYTESTORE_PHASE_FROZEN };
enum { KYTESTORE_HEALTH_HEALTHY, KYTESTORE_HEALTH_BROKEN_READONLY, KYTESTORE_HEALTH_BROKEN_NOT_AVAILABLE };
enum {
  KYTESTORE_RECOVERED = 1,
  KYTESTORE_TAIL_ROLLED_BACK = 2,
  KYTESTORE_WRITE_RECOVERY_REQUIRED = 4,
  KYTESTORE_RECOVERY_RETRY_PENDING = 8,
  KYTESTORE_REPAIR_INSTALLED = 16
};
enum { KYTESTORE_CHUNK_INFO_VERSION = 6, KYTESTORE_NODE_ID_MAX = 255, KYTESTORE_DISK_ID_MAX = 32 };
// Offsets without an observation are UINT64_MAX. unique_id=0 means unknown.
// server_replied is set only after validating the complete response and its CRC.
typedef struct kytestore_append_info {
  uint64_t chunk_id, expect_offset, request_length, assigned_offset, observed_eof, unique_id, request_tag;
  uint64_t rpc_expect_offset, rpc_length;  // Shared by all SDK calls coalesced into this RPC.
  uint32_t server_replied, cause_code;
  char node_id[KYTESTORE_NODE_ID_MAX + 1], disk_id[KYTESTORE_DISK_ID_MAX + 1];
} kytestore_append_info_t;
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_append_with_result(kytestore_client_t*, uint64_t id,
                                                                           uint64_t unique_id, uint64_t expect_offset,
                                                                           const void* data, uint64_t length,
                                                                           kytestore_append_info_t*,
                                                                           kytestore_error_t*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_mark_readonly(kytestore_client_t*, uint64_t id,
                                                                      uint64_t unique_id, uint64_t observed_eof,
                                                                      kytestore_error_t*);
enum {
  KYTESTORE_MAX_DAMAGE_RANGES = 8,
  KYTESTORE_DAMAGE_PAGE_CRC = 1,
  KYTESTORE_DAMAGE_SEQUENCE = 2,
  KYTESTORE_DAMAGE_FOOTER = 4,
  KYTESTORE_DAMAGE_MISSING_SUFFIX = 8,
  KYTESTORE_DAMAGE_STORAGE = 16,
  KYTESTORE_DAMAGE_EXCLUDED = 32,
  KYTESTORE_DAMAGE_UNKNOWN_RANGE = 64,
  KYTESTORE_DAMAGE_ALL = KYTESTORE_DAMAGE_PAGE_CRC | KYTESTORE_DAMAGE_SEQUENCE | KYTESTORE_DAMAGE_FOOTER |
                         KYTESTORE_DAMAGE_MISSING_SUFFIX | KYTESTORE_DAMAGE_STORAGE | KYTESTORE_DAMAGE_EXCLUDED |
                         KYTESTORE_DAMAGE_UNKNOWN_RANGE
};
typedef struct kytestore_page_range {
  uint64_t first, count;
} kytestore_page_range_t;
typedef struct kytestore_chunk_info {
  uint32_t struct_size;  // Initialize to sizeof(kytestore_chunk_info_t).
  uint32_t version;      // Set to KYTESTORE_CHUNK_INFO_VERSION.
  uint64_t id, observed_size, capacity, seal_time, lifecycle_chunk_journal_sn;
  uint32_t state, recovery_flags;
  uint32_t preallocate, phase, health;
  uint64_t readable_end;
  uint64_t seal_revision, final_size, target_seal_time, unique_id;
  uint32_t damage_reasons, damage_range_count;
  kytestore_page_range_t damaged_pages[KYTESTORE_MAX_DAMAGE_RANGES];
  uint64_t writer_epoch, freeze_operation_id;  // Nonzero for an instance frozen by writer recovery.
} kytestore_chunk_info_t;

// Local snapshots, safe alongside operations/Shutdown (not Close). Initialize
// output struct_size/version; snapshots include all queues, even with timing off.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_client_get_metrics(kytestore_client_t*, kytestore_client_metrics_t*,
                                                                     kytestore_error_t*);
// Standard OpenMetrics for one handle, no network or automatic uploader.
// required includes the trailing NUL. NULL buffer + zero capacity queries size.
// A short buffer returns INVALID_ARGUMENT, reports required, and is unchanged.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_client_metrics_text(kytestore_client_t*, char* buffer,
                                                                      uint64_t capacity, uint64_t* required,
                                                                      kytestore_error_t*);
KYTESTORE_CLIENT_API const char* kytestore_status_name(kytestore_status_t);
KYTESTORE_CLIENT_API void kytestore_client_options_v2_init(kytestore_client_options_v2_t*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_client_open_target(const kytestore_client_options_v2_t* options,
                                                                     const kytestore_client_target_options_t* target,
                                                                     kytestore_client_t** output,
                                                                     kytestore_error_t* error);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_client_open_v2(const kytestore_client_options_v2_t*,
                                                                 kytestore_client_t**, kytestore_error_t*);
KYTESTORE_CLIENT_API uint32_t kytestore_client_abi_version(void);
KYTESTORE_CLIENT_API void kytestore_client_options_init(kytestore_client_options_t* options);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_client_open(const kytestore_client_options_t* options,
                                                              kytestore_client_t** output, kytestore_error_t* error);
// Calls may originate concurrently on ordinary OS threads; Photon is internal.
// Shutdown rejects new work, drains accepted work, and is idempotent. It may
// overlap operations. Close frees the handle: all other API calls must first
// have returned, and no new calls may start. close(NULL) is harmless.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_client_shutdown(kytestore_client_t*, kytestore_error_t*);
KYTESTORE_CLIENT_API void kytestore_client_close(kytestore_client_t*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_create(kytestore_client_t*, uint64_t id, kytestore_error_t*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_create_with_profile(kytestore_client_t*, uint64_t id,
                                                                            uint64_t capacity, uint32_t preallocate,
                                                                            uint16_t replica_type,
                                                                            uint16_t ec_shard_index,
                                                                            kytestore_error_t*);
// Returns the local instance UID in the same confirmed Create reply. An error,
// including AlreadyExists, never grants ownership of an existing instance.
// A tagged Create still assigns its UID on the disk. Conditional inspection returns
// that local UID only while the same creation is installed.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_create_tagged(kytestore_client_t*, uint64_t id,
                                                                      uint64_t capacity, uint32_t preallocate,
                                                                      uint16_t replica_type, uint16_t shard,
                                                                      uint64_t creation_tag, uint64_t* uid,
                                                                      kytestore_error_t*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_inspect_creation(kytestore_client_t*, uint64_t id,
                                                                         uint64_t creation_tag, kytestore_chunk_info_t*,
                                                                         kytestore_error_t*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_create_unit(kytestore_client_t*, uint64_t id, uint64_t capacity,
                                                                    uint32_t preallocate, uint16_t replica_type,
                                                                    uint16_t ec_shard_index, uint64_t* created_uid,
                                                                    kytestore_error_t*);
// Capacity is positive and measured in user bytes. Preallocate is 1 to reserve
// storage at Create, or 0 to allocate data space on demand.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_create_with_options(kytestore_client_t*, uint64_t id,
                                                                            uint64_t capacity, uint32_t preallocate,
                                                                            kytestore_error_t*);
// A nonempty write can cross capacity once if its start is at or below capacity.
// Further nonempty appends fail after crossing capacity. A valid expected
// offset that differs from the current EOF returns OFFSET_MISMATCH without changing the Chunk.
// Append ACK means IO completion, not durable/request-atomic commit. No automatic
// retries. Disconnect before a complete response to any sent RPC yields
// OUTCOME_UNKNOWN. Reads may be reissued. Reconcile mutations before retrying.
// Append/Read (including read_into) accept at most HARD_LIMIT bytes (64 MiB).
// Above SOFT_LIMIT (16 MiB), log a sparse warning and continue through admission.
// Requests above the hard limit return REQUEST_TOO_LARGE without sending or splitting;
// invalid pointers/handles and arithmetic overflow are checked first.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_append(kytestore_client_t*, uint64_t id, uint64_t unique_id,
                                                               uint64_t expect_offset, const void* data,
                                                               uint64_t length, kytestore_error_t*);
// All public reads resolve the current instance of id on the target disk. A
// preceding get_info does not pin that instance across replacement or reuse.
// This exact read leaves the buffer unchanged and sets *bytes_read to zero on
// failure. The buffer must hold length bytes and stay valid until return.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_read(kytestore_client_t*, uint64_t id, uint64_t offset,
                                                             void* buffer, uint64_t length, uint64_t* bytes_read,
                                                             kytestore_error_t*);
// Borrowed destination: bytes_read=0 on failure, but the buffer may have partial
// bytes and must be discarded. This opt-in API avoids the compatibility read copy.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_read_into(kytestore_client_t*, uint64_t id, uint64_t offset,
                                                                  void* buffer, uint64_t length, uint64_t* bytes_read,
                                                                  kytestore_error_t*);
// Internal reconstruction reads must use the physical instance adopted in the group decision.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_read_unit(kytestore_client_t*, uint64_t id, uint64_t unique_id,
                                                                  uint64_t offset, void* buffer, uint64_t length,
                                                                  uint64_t* bytes_read, kytestore_error_t*);
// Allocate the final destination only after reserving Client resources. Called
// at most once, on the calling thread, before sending; NULL means allocation
// failure. The caller owns/frees the destination, and discards it on failure.
// The callback must not throw or reenter this Client (including Shutdown/Close).
typedef void* (*kytestore_read_allocator_t)(void* context, uint64_t length);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_read_allocated(kytestore_client_t*, uint64_t id,
                                                                       uint64_t offset, uint64_t length,
                                                                       kytestore_read_allocator_t, void* context,
                                                                       uint64_t* bytes_read, kytestore_error_t*);
// Includes Sealed/Broken/Deleted records. Does not claim a durable ACK boundary.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_get_info(kytestore_client_t*, uint64_t id,
                                                                 kytestore_chunk_info_t*, kytestore_error_t*);
// Flush this exact healthy, writable physical instance at its confirmed EOF.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_sync(kytestore_client_t*, uint64_t id, uint64_t unique_id,
                                                             uint64_t end, kytestore_error_t*);
// Supply the local unique_id observed when deciding to discard or delete.
// A different instance returns CONFLICT. Trim accepts bytes within the sealed EOF
// and discards only wholly covered interior data pages. An empty effective range succeeds.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_trim(kytestore_client_t*, uint64_t id, uint64_t unique_id,
                                                             uint64_t offset, uint64_t length, kytestore_error_t*);
typedef struct kytestore_seal_info {
  uint64_t final_size, revision, seal_time, observed_eof, unique_id;
  uint32_t server_replied;  // Verified reply, including errors without an observed EOF (UINT64_MAX).
} kytestore_seal_info_t;
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_seal(kytestore_client_t*, uint64_t id, uint64_t final_size,
                                                             uint64_t revision, uint64_t seal_time, uint64_t unique_id,
                                                             kytestore_seal_info_t*, kytestore_error_t*);
// Recovery operations require an explicitly bound node/disk and two nonzero identifiers.
// Freeze returns the local observation only after the write barrier is durable.
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_freeze(kytestore_client_t*, uint64_t id, uint64_t unique_id,
                                                               uint64_t writer_epoch, uint64_t freeze_operation_id,
                                                               kytestore_chunk_info_t*, kytestore_error_t*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_seal_frozen(kytestore_client_t*, uint64_t id,
                                                                    uint64_t final_size, uint64_t revision,
                                                                    uint64_t seal_time, uint64_t unique_id,
                                                                    uint64_t writer_epoch, uint64_t freeze_operation_id,
                                                                    kytestore_seal_info_t*, kytestore_error_t*);
KYTESTORE_CLIENT_API kytestore_status_t kytestore_chunk_delete(kytestore_client_t*, uint64_t id, uint64_t unique_id,
                                                               kytestore_error_t*);

#ifdef __cplusplus
}
#endif
#endif
