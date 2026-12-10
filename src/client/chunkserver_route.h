#pragma once
#include <photon/thread/thread.h>

#include "client/chunkserver_client.h"
#include "common/io_deadline.h"

namespace kytestore::client {
// One route per logical target, shared by its Photon connection lanes on one owner.
class ChunkServerRoute {
 public:
  using Deadline = kyte::v2::local::IoDeadline;
  explicit ChunkServerRoute(const ClientOptions& options)
      : target_(options.target),
        endpoint_{options.host, options.port, options.rdma_port},
        transport_protocol_(options.transport_protocol),
        rdma_(options.rdma_params),
        limit_(options.target_refresh_failures),
        resolve_(options.resolve_target),
        context_(options.resolve_context),
        refresh_due_(!endpoint_.HasPort()) {}
  static bool ValidEndpoint(const ChunkServerEndpoint&);
  const ChunkServerTarget& Target() const noexcept { return target_; }
  uint64_t Generation() const { return generation_; }
  bool CanRetryReadOnTcp(const ChunkServerClient& rpc) const { return endpoint_.port && rpc.FailedRdmaStream(); }
  bool Observe(uint64_t generation, const Result& result);
  Result Connect(ChunkServerClient& rpc, uint64_t& bound, Deadline deadline);

 private:
  void Invalidate();
  Result Refresh(Deadline);
  ChunkServerTarget target_;
  ChunkServerEndpoint endpoint_;
  const TransportProtocol transport_protocol_;  // First advertised transport attempted on a new lane.
  const kytestore_rdma_params_t rdma_;          // SDK proposal retained across route refresh and reconnect.
  uint32_t limit_, failures_ = 0;
  kytestore_resolve_target_fn resolve_;
  void* context_;
  bool refresh_due_;
  uint64_t generation_ = 1, next_lookup_us_ = 0;
  photon::mutex refresh_lock_;
};
}  // namespace kytestore::client
