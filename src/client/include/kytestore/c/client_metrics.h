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
  uint64_t buckets[KYTESTORE_CLIENT_METRICS_BUCKETS];  // Sample counts by latency bucket.
  uint64_t count;                                      // Total sampled observations.
  uint64_t sum_us;                                     // Sum of sampled microseconds.
} kytestore_client_histogram_t;
typedef struct kytestore_client_operation_metrics {
  uint64_t requests;          // Logical requests received.
  uint64_t completed;         // Logical requests completed.
  uint64_t failed;            // Logical requests completed with errors.
  uint64_t sampled_requests;  // Requests selected for detailed timing.
  uint64_t groups;            // Transport groups formed.
  uint64_t sampled_groups;    // Groups selected for detailed timing.
  uint64_t fragments;         // Fragments represented by the groups.
  kytestore_client_histogram_t
      request[KYTESTORE_CLIENT_REQUEST_STAGES];  // Per-request histograms indexed by request stage.
  kytestore_client_histogram_t group[KYTESTORE_CLIENT_GROUP_STAGES];  // Batch histograms indexed by group stage.
} kytestore_client_operation_metrics_t;
typedef struct kytestore_client_metrics {
  uint32_t struct_size;          // Caller-visible size of this ABI structure in bytes.
  uint32_t version;              // Client metrics ABI layout version.
  uint64_t sample_every;         // Sampling divisor for detailed timings.
  uint64_t queued;               // Requests waiting for dispatch.
  uint64_t queue_peak;           // Maximum requests waiting.
  uint64_t queued_bytes;         // Payload bytes waiting in the queue.
  uint64_t oldest_queued_us;     // Age of the oldest queued request in microseconds.
  uint64_t writer_blocked;       // Requests waiting on same-Chunk write serialization.
  uint64_t completing;           // Requests delivering completions.
  uint64_t inflight_bytes_peak;  // Peak bytes charged to active work.
  uint64_t preparing;            // Requests in preparation.
  uint64_t executing;            // Requests executing on transport lanes.
  uint64_t inflight;             // Concurrent in-flight requests.
  uint64_t inflight_peak;        // Peak concurrent requests.
  uint64_t inflight_bytes;       // Bytes reserved by in-flight requests.
  uint64_t request_limit;        // Configured request-count cap.
  uint64_t byte_limit;           // Configured byte cap.
  uint64_t channels;             // Transport lanes currently tracked.
  uint64_t active_channels;      // Lanes executing requests.
  uint64_t peak_channels;        // Peak active lanes.
  uint64_t retired_channels;     // Lanes retired by the Client.
  uint64_t rejected_requests;    // Rejections at the request cap.
  uint64_t rejected_bytes;       // Rejections at the byte cap.
  uint64_t queue_expired;        // Requests whose deadline expired in the queue.
  // Append (required expected offset) and Read.
  kytestore_client_operation_metrics_t operations[2];  // Operation counters for Append and Read.
} kytestore_client_metrics_t;
#endif
