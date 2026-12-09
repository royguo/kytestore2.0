#include <stdexcept>

#include "metaserver/group_claim_policy.h"
#include "metastore/provider.h"
#include "metastore/sql.h"
#include "metastore_bench_backend.h"

namespace kytestore::benchmarks::metaserver {
static void CheckSql(const auto& status) {
  if (!status.ok()) throw std::runtime_error(status.message);
}
BenchStores OpenBenchStores(unsigned callers, uint64_t cluster_id) {
  kyte::metastore::MetaStoreOptions options;
  CheckSql(kyte::metastore::MetaStoreOptions::FromEnvironment(options));
  if (options.backend != "postgres")
    throw std::invalid_argument("the PostgreSQL benchmark requires the postgres driver");
  options.pool_size = (callers + 1) / 2;
  options.io_timeout_seconds = 30;
  std::unique_ptr<kyte::meta::MetadataStore> first, second;
  const auto workers = kyte::meta::GroupClaimPolicy::kDefaultWorkers;
  CheckSql(kyte::metastore::Provider::Open(options, cluster_id, workers, first));
  CheckSql(first->ApplySchema());
  CheckSql(kyte::metastore::Provider::Open(options, cluster_id, workers, second));
  auto stats = std::make_shared<kyte::metastore::SqlPool>(options);
  return {std::move(first), std::move(second), [stats] {
            std::unique_ptr<kyte::metastore::SqlSession> db;
            CheckSql(stats->Acquire(db));
            kyte::metastore::SqlRows rows;
            CheckSql(db->Query("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')", {}, rows));
            return std::stoull(rows.at(0).at(0).value());
          }};
}
}  // namespace kytestore::benchmarks::metaserver
