#pragma once

#include "kyte/meta/store.h"
#include "kyte/metastore/mysql.h"
#include "kytestore/log.h"

namespace kyte::meta {
// Each instance uses one authoritative MySQL primary and serves one namespace.
// ApplySchema is an explicit deployment step. Serving a different or missing schema fails closed.
class MysqlMetadataStore final : public MetadataStore {
 public:
  static constexpr uint32_t kSchemaVersion = 13;
  MysqlMetadataStore(metastore::MetaStoreOptions options, uint64_t namespace_id);
  Status ReserveIds(const Call&, IdKind, uint64_t count, IdRange&) override;
  Status ApplySchema();
  Status CheckSchema();
  Status Run(const Call&, bool writable, const std::function<Status(Transaction&)>&) override;
  Status Background(const Call&, bool writable, const std::function<Status(Transaction&)>&) override;
  Status RunWorkClaim(const Call&, const std::function<Status(Transaction&)>&) override;
  Status ReadMapSnapshot(const Call&, const std::function<Status(Transaction&)>&) override;

 private:
  template <class Action>
  Status Execute(const Call&, Access, const Action&);
  Status Schema(bool apply);
  void LogFailure(const Call&, bool writable, const char* stage, const StoreFailure&);
  std::string endpoint_;
  metastore::MysqlPool pool_;
  metastore::MysqlPool background_pool_;
  uint64_t namespace_id_;
  std::array<kytestore::logging::RateLimit, 3> warnings_;
};
}  // namespace kyte::meta
