#pragma once
#include <photon/thread/thread.h>

#include "kyte/io_deadline.h"
#include "kytestore/client/chunkserver_client.h"

namespace kytestore::client {
// One route per logical target, shared by its Photon connection lanes on one owner.
class ChunkServerRoute {
 public:
  using Deadline = kyte::v2::local::IoDeadline;
  explicit ChunkServerRoute(const ClientOptions& options)
      : target_(options.target),
        endpoint_{options.host, options.port},
        limit_(options.target_refresh_failures),
        resolve_(options.resolve_target),
        context_(options.resolve_context),
        refresh_due_(!options.port) {}
  static bool ValidEndpoint(const ChunkServerEndpoint&);
  const ChunkServerTarget& Target() const noexcept { return target_; }
  uint64_t Generation() const { return generation_; }
  bool Observe(uint64_t generation, const Result& result);
  Result Connect(ChunkServerClient& rpc, uint64_t& bound, Deadline deadline);

 private:
  void Invalidate();
  Result Refresh(Deadline);
  ChunkServerTarget target_;
  ChunkServerEndpoint endpoint_;
  uint32_t limit_, failures_ = 0;
  kytestore_resolve_target_fn resolve_;
  void* context_;
  bool refresh_due_;
  uint64_t generation_ = 1, next_lookup_us_ = 0;
  photon::mutex refresh_lock_;
};
}  // namespace kytestore::client
