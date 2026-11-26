#ifndef KYTESTORE_C_CLIENT_METRICS_H
#define KYTESTORE_C_CLIENT_METRICS_H
#include <stdint.h>

enum {
  KYTESTORE_CLIENT_METRICS_VERSION = 4,
  KYTESTORE_CLIENT_METRICS_BUCKETS = 10,
  KYTESTORE_CLIENT_REQUEST_STAGES = 6,
  KYTESTORE_CLIENT_GROUP_STAGES = 9,
  KYTESTORE_CLIENT_METRICS_TEXT_CAPACITY = 131072
};
enum kytestore_client_request_stage {
  KYTESTORE_CLIENT_BRIDGE_WAIT,
  KYTESTORE_CLIENT_PREPARE,
  KYTESTORE_CLIENT_QUEUE_WAIT,
  KYTESTORE_CLIENT_EXECUTE,
  KYTESTORE_CLIENT_CALLER_RESUME,
  KYTESTORE_CLIENT_TOTAL
};
enum kytestore_client_group_stage {
  KYTESTORE_CLIENT_SELECT,
  KYTESTORE_CLIENT_DISPATCH,
  KYTESTORE_CLIENT_GROUP_PREPARE,
  KYTESTORE_CLIENT_REQUEST_CRC,
  KYTESTORE_CLIENT_REQUEST_CRC_WORK,
  KYTESTORE_CLIENT_SEND,
  KYTESTORE_CLIENT_RESPONSE_WAIT,
  KYTESTORE_CLIENT_RESPONSE_BODY,
  KYTESTORE_CLIENT_RESPONSE_CRC
};
typedef struct kytestore_client_histogram {
  // Disjoint bucket upper bounds in us: 1,10,100,500,1000,5000,10000,50000,100000,+Inf.
  uint64_t buckets[KYTESTORE_CLIENT_METRICS_BUCKETS];
  uint64_t count, sum_us;
} kytestore_client_histogram_t;
typedef struct kytestore_client_operation_metrics {
  uint64_t requests, completed, failed, sampled_requests, groups, sampled_groups, fragments;
  kytestore_client_histogram_t request[KYTESTORE_CLIENT_REQUEST_STAGES];
  kytestore_client_histogram_t group[KYTESTORE_CLIENT_GROUP_STAGES];
} kytestore_client_operation_metrics_t;
typedef struct kytestore_client_metrics {
  uint32_t struct_size, version;
  uint64_t sample_every;
  uint64_t queued, queue_peak, queued_bytes, oldest_queued_us, writer_blocked;
  uint64_t completing, inflight_bytes_peak;
  uint64_t preparing, executing, inflight, inflight_peak, inflight_bytes;
  uint64_t request_limit, byte_limit, channels, active_channels, peak_channels, retired_channels;
  uint64_t rejected_requests, rejected_bytes, queue_expired;
  // Append (required expected offset) and Read.
  kytestore_client_operation_metrics_t operations[2];
} kytestore_client_metrics_t;
#endif
