#pragma once
#include <atomic>

#include "client/control_endpoint_pool.h"
#include "rootserver/membership.h"

namespace kyte::root {
namespace resources {
struct Request;
struct Reply;
}  // namespace resources
namespace topology {
struct Request;
struct Reply;
}  // namespace topology
struct RootCall;
using RootTransport = Result (*)(const ChunkServerEndpoint&, RootCall&);
Result NativeRootTransport(const ChunkServerEndpoint&, RootCall&);
// Available from kyte_root_client_photon on a Photon owner thread.
Result PhotonRootTransport(const ChunkServerEndpoint&, RootCall&);

// A call has a bounded deadline. The owner schedules subsequent heartbeats even if every RS is offline.
class RootServerClient final : public RootService {
 public:
  explicit RootServerClient(std::vector<ChunkServerEndpoint> endpoints, RootTransport transport = NativeRootTransport,
                            control::RetryOptions options = {});
  Result Discover(ServiceDirectory&, uint64_t timeout_us = UINT64_MAX) const override;
  Result Discover(ServiceDirectory&, control::RetryBudget&) const override;
  Result PluginTopology(topology::Request&, topology::Reply&, uint64_t timeout_us) const;
  Result ResourceTopology(resources::Request&, resources::Reply&, uint64_t timeout_us) const;
  Result PublishMeta(const ControlServiceReport&) override;
  RootHeartbeatReply Report(const ChunkServerReport&, uint64_t session) override;
  Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint&, uint64_t timeout_us = UINT64_MAX,
                 uint64_t* session = nullptr) const override;
  Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t timeout_us = UINT64_MAX) const override;
  RootHeartbeatReply ManageDisk(const DiskPolicyRequest&, uint64_t timeout_us = LeasePolicy::kRpcTimeoutUs);
  uint64_t cluster_id() const noexcept override { return cluster_id_.load(); }
  control::RetryStats Stats() const { return peers_.Stats(); }

 private:
  struct Exchange;
  void Run(Exchange&, control::RetryBudget&) const;
  mutable control::ControlEndpointPool peers_;
  const RootTransport transport_;
  const Result configuration_;
  mutable std::atomic<uint64_t> cluster_id_{0};
};
}  // namespace kyte::root
