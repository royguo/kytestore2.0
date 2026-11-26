#pragma once

#include <mutex>
#include <unordered_map>

#include "kyte/metastore/mysql.h"
#include "kyte/root/store.h"

namespace kyte::root {
class MysqlRootStore final : public RootStore {
 public:
  MysqlRootStore(const metastore::MetaStoreOptions& options, uint64_t cluster_id)
      : cluster_id_(cluster_id), pool_(options) {}
  Result PublishMeta(const MetaServerReport&) override;
  Result ListMeta(const ChunkServerEndpoint&, uint64_t, std::vector<ChunkServerEndpoint>&) const override;
  Result Schema(SchemaAction) override;
  RootHeartbeatReply Report(const ChunkServerReport&, uint64_t session) override;
  Result ListDisks(const DiskPage&, std::vector<LiveDisk>&, uint64_t timeout_us) const override;
  Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint&, uint64_t timeout_us,
                 uint64_t* session = nullptr) const override;

 private:
  RootHeartbeatReply ReportTransaction(const ChunkServerReport&, uint64_t session);
  RootHeartbeatReply Register(metastore::MysqlSession&, const ChunkServerReport&);
  RootHeartbeatReply Renew(metastore::MysqlSession&, const ChunkServerReport&, uint64_t session);
  static Result StorageStatus(Result);
  static Result ReadClock(metastore::MysqlSession&, uint64_t& now);
  uint64_t Observe(const std::string& disk, uint64_t session, uint64_t renewals, uint64_t interval);
  static constexpr size_t kMaxObservations = 65536;
  struct Observation {
    uint64_t session;   // Registration session observed in the database.
    uint64_t renewals;  // Last renewal counter seen for this disk session in MySQL.
    uint64_t since;     // Local monotonic time in microseconds when that counter was first observed.
  };
  std::mutex mutex_;
  std::unordered_map<std::string, Observation> observations_;
  const uint64_t cluster_id_;
  mutable metastore::MysqlPool pool_;
};
}  // namespace kyte::root
