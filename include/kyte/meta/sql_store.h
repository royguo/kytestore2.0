#pragma once

#include "kyte/meta/group_claim_policy.h"
#include "kyte/meta/store.h"
#include "kyte/metastore/sql.h"
#include "kytestore/log.h"

namespace kyte::meta {
// Each instance uses one authoritative SQL primary and serves one namespace.
// ApplySchema is an explicit deployment step. Serving a different or missing schema fails closed.
class SqlMetadataStore final : public MetadataStore {
 public:
  static constexpr uint32_t kCatalogSchemaVersion = 27;
  static constexpr uint32_t kPostgresSchemaVersion =
      30;  // Physical work can await reconciliation outside the due index.
  SqlMetadataStore(metastore::MetaStoreOptions options, uint64_t namespace_id,
                   unsigned claim_workers = GroupClaimPolicy::kDefaultWorkers);
  Status ReserveIds(const Call&, IdKind, uint64_t count, IdRange&) override;
  std::optional<Status> TryCreateBlob(const Call&, const BlobCreateRows&) override;
  Status ApplySchema();
  Status CheckSchema();
  Status Run(const Call&, bool writable, const std::function<Status(Transaction&)>&) override;
  Status Background(const Call&, bool writable, const std::function<Status(Transaction&)>&) override;
  Status RunGcPage(const Call&, const std::function<Status(Transaction&)>&) override;
  Status RunWriterPublication(const Call&, const std::function<Status(Transaction&)>&) override;
  Status RunUnitReceipts(const Call&, const std::function<Status(Transaction&)>&) override;
  bool ForegroundBusy() const override { return pool_.Saturated(); }
  void Metrics(protocol::OpenMetricsCounters&) const override;
  Status RunCatalogMaintenance(const Call&, const std::function<Status(Transaction&)>&) override;
  Status RunWorkResult(const Call&, const std::function<Status(Transaction&)>&) override;
  Status RunWorkClaim(const Call&, const std::function<Status(Transaction&)>&) override;
  Status ReadOne(const Call&, const StoreKey&, std::optional<StoreRow>&) override;
  Status ReadMapSnapshot(const Call&, const std::function<Status(Transaction&)>&) override;

 private:
  template <class Action>
  Status Execute(const Call&, Access, const Action&,
                 metastore::SqlSession::Isolation = metastore::SqlSession::Isolation::SessionDefault);
  metastore::SqlPool& PoolFor(Access);
  Status Schema(bool apply);
  void LogFailure(const Call&, bool writable, const char* stage, const StoreFailure&);
  std::string endpoint_;
  bool postgres_;
  metastore::SqlPool pool_;
  metastore::SqlPool physical_pool_;
  metastore::SqlPool background_pool_;
  uint64_t namespace_id_;
  std::array<kytestore::logging::RateLimit, 3> warnings_;
};
}  // namespace kyte::meta
