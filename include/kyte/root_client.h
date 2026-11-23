#pragma once

#include "kyte/chunkserver_membership.h"
#include "kyte/protocol/root_rpc.h"

namespace kyte::v2::local {
// All calls run on the CS Photon owner. Each exchange owns its socket across yields.
class NetworkRootServerClient final : public RootServerClient {
 public:
  explicit NetworkRootServerClient(std::vector<ChunkServerEndpoint> endpoints) : endpoints_(std::move(endpoints)) {}
  RootHeartbeatReply Report(const ChunkServerReport&,uint64_t session) override;
  Result Resolve(std::string_view node,std::string_view disk,ChunkServerEndpoint& endpoint,uint64_t timeout_us) const override;
 private:
  static constexpr uint64_t kTimeoutUs = 3000000;
  root::RootWire::Reply Exchange(const root::RootWire::Request&,uint64_t timeout_us) const;
  std::vector<ChunkServerEndpoint> endpoints_;
  mutable size_t preferred_=0;
};
}  // namespace kyte::v2::local
