#pragma once

#include <memory>

#include "metastore/sql.h"
#include "rootserver/membership.h"

namespace kyte::root {
// The service owns the membership contract. Each adapter owns its physical schema.
class RootStore : public Membership {
 public:
  enum class SchemaAction { Check, Apply };
  virtual RootHeartbeatReply ManageDisk(const DiskPolicyRequest&) = 0;
  virtual Result Schema(SchemaAction) = 0;
  virtual metastore::SqlPoolStats PoolStats() const { return {}; }
  virtual Result PublishMeta(const MetaServerReport&) = 0;
  virtual Result ListMeta(const ChunkServerEndpoint& after, uint64_t limit,
                          std::vector<ChunkServerEndpoint>&) const = 0;
  uint64_t namespace_id() const noexcept { return namespace_id_; }
  static Result Open(const metastore::MetaStoreOptions&, uint64_t cluster_id, std::unique_ptr<RootStore>&);

 protected:
  uint64_t namespace_id_ = 0;
};
}  // namespace kyte::root
