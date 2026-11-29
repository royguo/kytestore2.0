#include "kyte/metastore/sql.h"

#ifdef KYTE_WITH_MYSQL
#include "kyte/metastore/mysql.h"
#endif
#ifdef KYTE_WITH_POSTGRES
#include "postgres/session.h"
#endif

namespace kyte::metastore {
SqlPool::SqlPool(const MetaStoreOptions& options, Isolation isolation) {
#ifdef KYTE_WITH_POSTGRES
  if (options.backend == "postgres") driver_ = OpenPostgresPool(options, isolation);
#endif
#ifdef KYTE_WITH_MYSQL
  if (options.backend == "mysql") driver_ = std::make_unique<MysqlPool>(options, isolation);
#endif
}
Result SqlPool::Acquire(std::unique_ptr<SqlSession>& out) {
  return driver_ ? driver_->Acquire(out) : Result{Code::kUnsupported, "selected metastore driver is not in this build"};
}
std::string SqlDialect::Authority() const {
  if (!postgres)
    return "CASE WHEN @@GLOBAL.read_only OR @@GLOBAL.super_read_only THEN 'read_only' "
           "WHEN @@GLOBAL.innodb_flush_log_at_trx_commit<>1 THEN 'redo_not_durable' "
           "WHEN @@GLOBAL.log_bin AND @@GLOBAL.sync_binlog<>1 THEN 'binlog_not_durable' ELSE 'primary' END";
  return "CASE WHEN pg_is_in_recovery() OR current_setting('transaction_read_only')='on' THEN 'read_only' "
         "WHEN current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' "
         "OR current_setting('synchronous_commit') NOT IN ('on','remote_apply') THEN 'wal_not_durable' "
         "ELSE 'primary' END";
}
std::string SqlDialect::Clock() const {
  return postgres ? "CAST(EXTRACT(EPOCH FROM statement_timestamp())*1000000 AS BIGINT)"
                  : "CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS UNSIGNED)";
}
}  // namespace kyte::metastore
