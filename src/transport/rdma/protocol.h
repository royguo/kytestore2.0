#pragma once

#include <arpa/inet.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

namespace kytestore::wire::rdma {
// Each SEND starts with the number of receives actually reposted. The CQE gives the remaining payload size.
// A SEND containing only this word returns credit. Chunk headers, request IDs and CRCs are carried as stream data.
inline constexpr size_t kCreditBytes = sizeof(uint32_t);
inline constexpr uint32_t kPayload = 256U << 10;
inline constexpr uint32_t kReceives = 8;
inline constexpr uint32_t kSends = 5;  // A 1 MiB Chunk frame includes its header and spans five data SENDs.
inline constexpr size_t kStride = kPayload + kCreditBytes;
inline constexpr size_t kRegisteredBytes = (kReceives + kSends) * kStride;
inline constexpr uint32_t kVersion = 0x4b565201;  // "KVR", version 1, exchanged in RDMA CM private data.
using Hello = std::array<uint32_t, 3>;

inline Hello Handshake(uint32_t payload = kPayload) { return {htonl(kVersion), htonl(payload), htonl(kReceives)}; }
struct Peer {
  uint32_t payload = 0;  // Maximum stream bytes accepted in one remote RQ slot.
  uint32_t slots = 0;    // Receives posted before the CM handshake.
  bool Decode(std::span<const unsigned char> bytes) {
    // Some providers pad the private data to the transport maximum.
    if (bytes.size() < sizeof(Hello)) return false;
    Hello hello;
    std::memcpy(hello.data(), bytes.data(), sizeof(hello));
    payload = ntohl(hello[1]);
    slots = ntohl(hello[2]);
    return ntohl(hello[0]) == kVersion && payload > 0 && payload <= kPayload && slots >= 3 && slots <= kReceives;
  }
};
struct Counters {
  uint64_t data_tx = 0;      // Data SENDs successfully posted.
  uint64_t data_rx = 0;      // Data receive CQEs processed.
  uint64_t credit_tx = 0;    // Standalone receive credit messages posted.
  uint64_t credit_rx = 0;    // Standalone credit CQEs processed.
  uint64_t send_cqe = 0;     // SEND completions that returned a registered slot.
  uint64_t credit_wait = 0;  // Sends that needed progress while only the control reserve remained.
  uint64_t sleeps = 0;       // Waits on the worker's completion or disconnect file descriptors.
};
}  // namespace kytestore::wire::rdma
