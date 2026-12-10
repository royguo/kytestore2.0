#pragma once
#include <stdint.h>

// First protocol to try when binding a ChunkServer data connection. Zero selects TCP.
// If this protocol is unavailable, the SDK tries the other advertised protocol for the same disk.
typedef enum { KYTESTORE_TRANSPORT_TCP = 0, KYTESTORE_TRANSPORT_RDMA = 1 } kytestore_transport_protocol_t;

#ifdef __cplusplus
namespace kytestore {
enum class TransportProtocol { kTCP = KYTESTORE_TRANSPORT_TCP, kRDMA = KYTESTORE_TRANSPORT_RDMA };
}  // namespace kytestore
#endif

// Optional requests from one SDK instance. Zero selects automatic sizing independently for each field.
typedef struct {
  uint32_t max_sge;       // Maximum local scatter entries per CS one-sided WR on this SDK's connections.
  uint32_t direct_depth;  // Requested outstanding one-sided WRs per direction, subject to CS and device limits.
} kytestore_rdma_params_t;

typedef struct {
  uint32_t read_sge;     // CS scatter width when pulling a Blob Append from this SDK.
  uint32_t write_sge;    // CS scatter width when delivering a Blob Read to this SDK.
  uint32_t read_depth;   // Negotiated maximum outstanding RDMA READs on the probed connection.
  uint32_t write_depth;  // Effective maximum outstanding RDMA WRITEs on the probed connection.
} kytestore_rdma_qp_info_t;
