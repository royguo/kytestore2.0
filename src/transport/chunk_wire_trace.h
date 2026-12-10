#pragma once

#include <algorithm>
#include <cerrno>
#include <optional>

#include "common/log.h"
#include "common/request_context.h"
#include "protocol/chunk_rpc.h"
#include "transport/chunk_socket.h"

namespace kytestore::wire {
class ChunkWireTrace {
 public:
  enum Direction { Rx, Tx };
  struct Transfer {
    uint64_t calls = 0;      // Nonempty socket calls attempted, including EOF and errors.
    uint64_t bytes = 0;      // Bytes returned by successful calls, including framing where observed.
    uint64_t partial = 0;    // Positive completions shorter than the offered byte window.
    uint64_t max_iov = 0;    // Largest number of descriptors in an offered window, one for a scalar call.
    uint64_t ns = 0;         // Wall time inside socket calls including readiness waits and fiber resumption.
    uint64_t max_offer = 0;  // Largest byte window offered in a single socket call.
    uint64_t max_done = 0;   // Largest positive byte count returned by a single socket call.
  };
  // Only explicit or sampled Append and Read RPCs attach counters to the borrowed stream.
  ChunkWireTrace(ChunkStream&, const kytestore_trace_options_t&, Operation, bool server, uint64_t chunk, uint64_t tag,
                 uint64_t started, logging::Fields target);
  ~ChunkWireTrace();
  ChunkWireTrace(const ChunkWireTrace&) = delete;
  template <class Fn>
  static ssize_t Call(const ChunkStream& s, Direction dir, size_t offered, int iov, Fn io) {
    if (!s.wire) return io();
    auto& transfer = s.wire->data_->transfers[dir];
    const auto start = SystemUtil::MonotonicNanos();
    const ssize_t n = io();
    const int error = errno;
    transfer.ns += SystemUtil::MonotonicNanos() - start;
    ++transfer.calls;
    transfer.max_iov = std::max(transfer.max_iov, uint64_t(iov));
    transfer.max_offer = std::max(transfer.max_offer, uint64_t(offered));
    if (n > 0) {
      transfer.max_done = std::max(transfer.max_done, uint64_t(n));
      transfer.bytes += n;
      transfer.partial += size_t(n) < offered;
    } else {
      s.wire->data_->io_error = n ? error : ECONNRESET;
    }
#ifdef KYTE_ENABLE_RDMA
    if (s.transport == TransportProtocol::kRDMA) s.wire->data_->latest = rdma::Observe(s);
#endif
    errno = error;
    return n;
  }
#ifdef KYTE_ENABLE_RDMA
  static void PlacementFinished(const ChunkStream& s, uint64_t started, int error) {
    if (!s.wire) return;
    auto& data = *s.wire->data_;
    data.placement_ns += SystemUtil::MonotonicNanos() - started;
    data.latest = rdma::Observe(s);
    if (error) data.io_error = error;
  }
#endif
  static void ResponseHeaderRead(const ChunkStream& s) noexcept {
    if (s.wire) s.wire->data_->header_rx_ns = s.wire->data_->transfers[Rx].ns;
  }
  static void ResponseComplete(const ChunkStream& s) noexcept {
    if (s.wire) s.wire->data_->complete = true;
  }
  // An opt-in per-lane sampler for callers such as blob_fio using the asynchronous Blob SDK.
  class Sampler {
   public:
    Sampler();
    kytestore_trace_options_t Select(kytestore_trace_options_t caller, Operation op, client::RequestOrigin origin);

   private:
    uint64_t every_ = 0;  // Trace one in this many data RPCs per lane, zero disables sampling.
    uint64_t skip_ = 0;   // Remaining eligible calls before the next forced sample.
  };

 private:
  struct Data {
    kytestore_trace_options_t policy;  // Wire correlation ID and the caller's emission policy.
    Operation op;                      // Physical Append or Read operation.
    bool server;                       // Server receives a body after decoding its request header.
    uint64_t chunk;                    // Physical Chunk requested by the caller.
    uint64_t tag;                      // Connection-local request sequence.
    uint64_t started;                  // Local monotonic start time in microseconds.
    logging::Fields target;            // Stable node and disk names borrowed from the established connection.
    int sndbuf;                        // Local SO_SNDBUF reported by the live stream, or -1 if unavailable.
    int rcvbuf;                        // Local SO_RCVBUF reported by the live stream, or -1 if unavailable.
    int io_error = 0;                  // Errno of the last failed stream call; EOF is reported as ECONNRESET.
    bool complete = false;      // The CS sent the complete reply, or the client received it and verified its CRC.
    uint64_t header_rx_ns = 0;  // Client socket time spent receiving the response header, including server execution.
    uint64_t placement_ns = 0;  // Time registering CS pages, posting one-sided WRs and awaiting their CQEs.
    rdma::Counters baseline{}, latest{};  // Snapshots taken while the underlying stream is still alive.
    Transfer transfers[2]{};              // Per-direction socket observations indexed by Rx and Tx.
  };
  ChunkStream& stream_;       // Only the stream view is accessed after the client may have closed the socket.
  std::optional<Data> data_;  // Disengaged for ordinary RPCs so counters and clocks are untouched.
};
}  // namespace kytestore::wire
