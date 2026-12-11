#pragma once
#include "kytestore/c/blob.h"

#ifdef __cplusplus
extern "C" {
#endif
enum { KYTESTORE_RESOURCE_NAME_MAX = 128, KYTESTORE_RESOURCE_REQUEST_ID_MAX = 32, KYTESTORE_RESOURCE_BATCH_MAX = 1024 };
typedef struct {
  uint16_t namespace_id;  // Business namespace; zero selects default.
  kytestore_blob_string_view_t
      directory;  // Optional independent map within the namespace; empty selects its default map.
} kytestore_resource_scope_t;
typedef struct {
  uint64_t resource_id;                     // Plugin-defined resource, including zero.
  kytestore_blob_string_view_t from_group;  // Required current owner; empty requires an unassigned resource.
  kytestore_blob_string_view_t to_group;    // New owner; empty releases the resource.
} kytestore_resource_change_t;
typedef struct {
  kytestore_blob_string_view_t name;  // Stable logical owner within the namespace and directory.
  size_t count;                       // Number of resources currently held; an existing group may be empty.
  const uint64_t* resources;          // Increasing resource IDs, borrowed until snapshot_free.
} kytestore_resource_group_t;
typedef struct kytestore_resource_snapshot_storage kytestore_resource_snapshot_storage_t;
typedef struct {
  uint64_t revision;                         // Map version, zero before the first successful change.
  size_t group_count;                        // Includes groups which have transferred or released their last resource.
  const kytestore_resource_group_t* groups;  // Byte-ordered groups and their sets at this revision.
  kytestore_resource_snapshot_storage_t* storage;  // SDK-owned backing storage; release with snapshot_free.
} kytestore_resource_snapshot_t;

// Read one consistent map. Start with a zeroed snapshot. A concurrent change across pages returns CONFLICT.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_read_assignments(kytestore_blob_client_t*,
                                                                           kytestore_resource_scope_t,
                                                                           kytestore_resource_snapshot_t*);
KYTESTORE_BLOB_API void kytestore_blob_resource_snapshot_free(kytestore_resource_snapshot_t*);

// Atomically check the version and all from_group values, then move the entire batch. Each ID may occur once.
// Use the same nonempty request_id (up to 32 bytes), revision and changes when retrying an uncertain result.
// Identical retries return the recorded decision. Reusing an ID with other arguments returns CONFLICT.
// Directory and group names accept up to 128 bytes, excluding ASCII controls. Strings are byte-exact.
KYTESTORE_BLOB_API kytestore_blob_status_t kytestore_blob_apply_assignments(kytestore_blob_client_t*,
                                                                            kytestore_resource_scope_t,
                                                                            uint64_t expected_revision,
                                                                            kytestore_blob_string_view_t request_id,
                                                                            const kytestore_resource_change_t* changes,
                                                                            size_t count, uint64_t* committed_revision);
#ifdef __cplusplus
}
#endif
