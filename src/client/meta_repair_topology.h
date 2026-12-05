#pragma once

#include "client/repair_client.h"
#include "client/root_client.h"
#include "metaserver/maintenance.h"

namespace kyte::v2::local {
class MetaRepairTopologyClient final : public RepairTopologyClient {
 public:
  MetaRepairTopologyClient(root::RootService& roots, kytestore::ChunkServerTarget target)
      : roots_(roots), target_(std::move(target)) {}
  Result Resolve(uint64_t id, RepairTopology&, IoDeadline) override;
  Result AuthorizeInstall(uint64_t, const RepairTopology&, uint64_t, IoDeadline) override;
  Result CheckInstallation(uint64_t, const RepairTopology&, IoDeadline) override;

 private:
  Result Request(uint64_t, RepairTopology*, const RepairTopology*, IoDeadline, uint64_t staged_uid = 0);
  Result Translate(uint64_t id, const meta::RepairView&, RepairTopology&) const;
  root::RootService& roots_;
  kytestore::ChunkServerTarget target_;
  control::ControlEndpointPool peers_{control::Service::Meta};
};
}  // namespace kyte::v2::local
