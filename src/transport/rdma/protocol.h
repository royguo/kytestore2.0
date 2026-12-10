#pragma once

#include <arpa/inet.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

#include "transport/rdma/queue_pair.h"

namespace kytestore::wire::rdma {
// Each SEND starts with the number of receives actually reposted. The CQE gives the remaining payload size.
// A SEND containing only this word returns credit. Chunk headers, request IDs and CRCs are carried as stream data.
inline constexpr size_t kCreditBytes = sizeof(uint32_t);
inline constexpr uint32_t kPayload = 256U << 10;
inline constexpr uint32_t kReceives = 8;
inline constexpr uint32_t kSends = 5;  // A 1 MiB Chunk frame includes its header and spans five data SENDs.
inline constexpr size_t kStride = kPayload + kCreditBytes;
inline constexpr size_t kRegisteredBytes = (kReceives + kSends) * kStride;
inline constexpr uint32_t kVersion = 0x4b565201;        // "KVR", version 1, exchanged in RDMA CM private data.
inline constexpr uint32_t kDirectVersion = 0x4b445201;  // Versioned, optional direct-placement extension.
inline constexpr size_t kDirectThreshold = 64U << 10;
inline constexpr unsigned kPush = 1, kPull = 2;        // CS may WRITE a read result or READ an append source.
inline constexpr uint32_t kQueueVersion = 0x4b515001;  // Optional SDK policy and BindTarget QP report, version 1.
using Hello = std::array<uint32_t, 8>;

inline Hello Handshake(unsigned modes = 0, kytestore_rdma_params_t params = {}) {
  return {htonl(kVersion), htonl(kPayload),      htonl(kReceives),      htonl(kDirectVersion),
          htonl(modes),    htonl(kQueueVersion), htonl(params.max_sge), htonl(params.direct_depth)};
}
// BindTarget uses its otherwise unused reply Offset word, protected by the existing frame CRC.
inline uint64_t PackPlan(const QueuePairPlan& qp) {
  return uint64_t{kQueueVersion} << 32 | qp.read_sge << 24 | qp.write_sge << 16 | qp.read_depth << 8 | qp.write_depth;
}
inline bool UnpackPlan(uint64_t word, kytestore_rdma_qp_info_t& out) {
  if (word >> 32 != kQueueVersion) return false;
  kytestore_rdma_qp_info_t qp{uint8_t(word >> 24), uint8_t(word >> 16), uint8_t(word >> 8), uint8_t(word)};
  if (std::max({qp.read_sge, qp.write_sge, qp.read_depth, qp.write_depth}) > kPlacementPages ||
      bool(qp.read_sge) != bool(qp.read_depth) || bool(qp.write_sge) != bool(qp.write_depth))
    return false;
  out = qp;
  return true;
}
struct Peer {
  uint32_t payload = 0;              // Maximum stream bytes accepted in one remote RQ slot.
  uint32_t slots = 0;                // Receives posted before the CM handshake.
  unsigned modes = 0;                // Peer accepts the versioned descriptor and one-sided Chunk RPC protocol.
  bool tuning = false;               // Peer implements per-SDK QP negotiation and the verified bind report.
  kytestore_rdma_params_t params{};  // Per-instance requests from the SDK, zero for an automatic or older peer.
  bool Decode(std::span<const unsigned char> bytes) {
    // Some providers pad the private data to the transport maximum.
    if (bytes.size() < 3 * sizeof(uint32_t)) return false;
    Hello hello{};
    std::memcpy(hello.data(), bytes.data(), std::min(bytes.size(), sizeof(hello)));
    modes = bytes.size() >= 5 * sizeof(uint32_t) && ntohl(hello[3]) == kDirectVersion
                ? ntohl(hello[4]) & (kPush | kPull)
                : 0;
    tuning = bytes.size() >= sizeof(hello) && ntohl(hello[3]) == kDirectVersion && ntohl(hello[5]) == kQueueVersion;
    params = tuning ? kytestore_rdma_params_t{ntohl(hello[6]), ntohl(hello[7])} : kytestore_rdma_params_t{};
    payload = ntohl(hello[1]);
    slots = ntohl(hello[2]);
    return ntohl(hello[0]) == kVersion && payload > 0 && payload <= kPayload && slots >= 3 && slots <= kReceives;
  }
};
struct Counters {
  uint64_t data_tx = 0;          // Data SENDs successfully posted.
  uint64_t data_rx = 0;          // Data receive CQEs processed.
  uint64_t credit_tx = 0;        // Standalone receive credit messages posted.
  uint64_t credit_rx = 0;        // Standalone credit CQEs processed.
  uint64_t send_cqe = 0;         // SEND completions that returned a registered slot.
  uint64_t credit_wait = 0;      // Sends that needed progress while only the control reserve remained.
  uint64_t staged_tx = 0;        // Bytes copied into TX slots, including RPC control bytes.
  uint64_t staged_rx = 0;        // Bytes copied out of RX slots, including RPC control bytes.
  uint64_t read_wr = 0;          // RDMA READs posted by CS to pull Append data.
  uint64_t write_wr = 0;         // RDMA WRITEs posted by CS to deliver Read data.
  uint64_t direct_bytes = 0;     // Logical bytes with successful one-sided completions on this QP.
  uint64_t registrations = 0;    // Successful payload MR registrations, excluding the stream slab.
  uint64_t cache_hits = 0;       // CS pool mappings reused on the same PD.
  uint64_t inline_fallback = 0;  // Direct transfers declined before posting or after quiescing a completed prefix.
  uint64_t direct_waits = 0;     // CQ progress calls made because the one-sided posting window was full.
  unsigned write_sge = 0, read_sge = 0;  // Negotiated CS scatter limits recorded as gauges.
  unsigned write_depth = 0;              // Maximum one-sided posts independent of the five stream SEND slots.
  unsigned read_depth = 0;               // Negotiated CS limit on outstanding RDMA READs.
  uint64_t sleeps = 0;                   // Waits on the worker's completion or disconnect file descriptors.
};
}  // namespace kytestore::wire::rdma
