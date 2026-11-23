#pragma once

#include "kyte/metastore/mysql.h"
#include "kyte/root/store.h"
#include <mutex>
#include <unordered_map>

namespace kyte::root {
class MysqlRootStore final : public RootStore {
 public:
  explicit MysqlRootStore(const metastore::MetaStoreOptions& options) : pool_(options) {}
  Result Schema(SchemaAction) override;
  RootHeartbeatReply Report(const ChunkServerReport&, uint64_t session) override;
  Result Resolve(std::string_view node, std::string_view disk, ChunkServerEndpoint&, uint64_t timeout_us) const override;
 private:
  RootHeartbeatReply Register(metastore::MysqlSession&, const ChunkServerReport&);
  RootHeartbeatReply Renew(metastore::MysqlSession&, const ChunkServerReport&, uint64_t session);
  static Result StorageStatus(Result);
  static Result ReadClock(metastore::MysqlSession&, uint64_t& now);
  uint64_t Observe(const std::string& disk, uint64_t session, uint64_t renewals, uint64_t interval);
  static constexpr size_t kMaxObservations = 65536;
  struct Observation { uint64_t session, renewals, since; };
  std::mutex mutex_;
  std::unordered_map<std::string, Observation> observations_;
  mutable metastore::MysqlPool pool_;
};
}  // namespace kyte::root
