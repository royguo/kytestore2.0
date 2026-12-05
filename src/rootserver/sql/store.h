#pragma once

#include <mutex>
#include <unordered_map>

#include "metastore/sql.h"
#include "rootserver/store.h"

namespace kyte::root {
class SqlRootStore final : public RootStore {
 public:
  SqlRootStore(const metastore::MetaStoreOptions& options, uint64_t cluster_id)
      : cluster_id_(cluster_id), pool_(options) {}
  Result PublishService(std::string_view, const ControlServiceReport&) override;
  Result Inventory(const InventoryPage&, std::vector<InventoryEntry>&) const override;
  Result ListMeta(const ChunkServerEndpoint&, uint64_t, std::vector<ChunkServerEndpoint>&) const override;
  RootHeartbeatReply ManageDisk(const DiskPolicyRequest&) override;
  Result Schema(SchemaAction) override;
  metastore::SqlPoolStats PoolStats() const override { return pool_.Stats(); }
  RootHeartbeatReply Report(const ChunkServerReport&, uint64_t session) override;
  Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t timeout_us) const override;
  Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint&, uint64_t timeout_us,
                 uint64_t* session = nullptr) const override;

 private:
  RootHeartbeatReply ReportTransaction(const ChunkServerReport&, uint64_t session);
  RootHeartbeatReply Register(metastore::SqlSession&, const ChunkServerReport&);
  RootHeartbeatReply Renew(metastore::SqlSession&, const ChunkServerReport&, uint64_t session);
  static bool DecodePolicy(const std::optional<std::string>&, const std::optional<std::string>&, DiskPolicy&);
  static Result StorageStatus(Result);
  static Result ReadClock(metastore::SqlSession&, uint64_t& now);
  uint64_t Observe(const std::string& disk, uint64_t session, uint64_t renewals, uint64_t interval);
  static constexpr size_t kMaxObservations = 65536;
  struct Observation {
    uint64_t session;   // Registration session observed in the database.
    uint64_t renewals;  // Last renewal counter seen for this disk session in the database.
    uint64_t since;     // Local monotonic time in microseconds when that counter was first observed.
  };
  std::mutex mutex_;
  std::unordered_map<std::string, Observation> observations_;
  const uint64_t cluster_id_;
  mutable metastore::SqlPool pool_;
};
}  // namespace kyte::root
