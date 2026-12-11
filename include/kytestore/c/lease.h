#pragma once
#include "kytestore/c/blob.h"

#ifdef __cplusplus
extern "C" {
#endif
enum { KYTESTORE_LEASE_MAX_TTL_MS = 86400000 };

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
#ifdef __cplusplus
}
#endif
