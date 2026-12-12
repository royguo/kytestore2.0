#pragma once
#include "kytestore/c/blob.h"

#ifdef __cplusplus
extern "C" {
#endif
enum { KYTESTORE_LEASE_MAX_TTL_MS = 86400000, KYTESTORE_LEASE_HEAD_BATCH_MAX = 1024 };

typedef enum {
  KYTESTORE_LEASE_ACQUIRE = 1,
  KYTESTORE_LEASE_RENEW,
  KYTESTORE_LEASE_RELEASE,
  KYTESTORE_LEASE_PUBLISH
} kytestore_lease_action_t;

typedef struct {
  uint64_t owner;            // Caller-selected nonzero owner identity, zero when unheld.
  uint64_t fence;            // Monotonic generation for this (namespace, resource), retained after release.
  uint64_t expires_us;       // Absolute expiry on the metastore clock, in microseconds.
  kytestore_blob_id_t head;  // Last Blob pointer published under this lock, zero before first publication.
} kytestore_lease_state_t;

// Acquire with fence zero. Renew, release and publish require the exact live owner and fence.
// Acquire and renew take a TTL in milliseconds (1..86400000). Publish only changes the guarded head.
KYTESTORE_BLOB_API kytestore_blob_status_t
kytestore_blob_change_lease(kytestore_blob_client_t* client, uint16_t namespace_id,
                            kytestore_blob_string_view_t resource, kytestore_lease_action_t action, uint64_t owner,
                            uint64_t fence, uint32_t ttl_ms, kytestore_blob_id_t head, kytestore_lease_state_t* result);
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_inspect_lease(kytestore_blob_client_t* client,
                                                                        uint16_t namespace_id,
                                                                        kytestore_blob_string_view_t resource,
                                                                        kytestore_lease_state_t* result);
// A directory contains independent persistent head IDs. Bind a sorted, unique batch to one live grant
// by passing a zero next_head. A conflicting live grant makes the entire batch BUSY. A binding lasts
// until the parent expires or is released. Rebinding preserves the last published pointer for each ID.
// A nonzero next_head publishes to exactly one already bound ID under the same owner and fence.
// On success write count heads in caller order to results. Unpublished IDs return zero.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_change_lease_heads(
    kytestore_blob_client_t* client, uint16_t namespace_id, kytestore_blob_string_view_t resource, uint64_t owner,
    uint64_t fence, kytestore_blob_string_view_t directory, const uint64_t* ids, size_t count,
    kytestore_blob_id_t next_head, kytestore_blob_id_t* results);
#ifdef __cplusplus
}
#endif
