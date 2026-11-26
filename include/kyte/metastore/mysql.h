#pragma once

#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <variant>
#include <vector>

#include "kyte/metastore/options.h"

namespace kyte::metastore {
struct MysqlBytes {
  std::string_view value;
};
using MysqlParam = std::variant<std::nullptr_t, uint64_t, std::string_view, MysqlBytes>;
using MysqlParams = std::initializer_list<MysqlParam>;
using MysqlRows = std::vector<std::vector<std::optional<std::string>>>;
struct MysqlPoolState;
class MysqlSession;

// A lease pins a physical connection. Destruction rolls back unfinished transactions.
class MysqlPool {
 public:
  enum class Isolation { ReadCommitted, Serializable };
  explicit MysqlPool(MetaStoreOptions options, Isolation isolation = Isolation::ReadCommitted);
  ~MysqlPool();
  MysqlPool(const MysqlPool&) = delete;
  MysqlPool& operator=(const MysqlPool&) = delete;
  Result Acquire(std::unique_ptr<MysqlSession>&);

 private:
  std::shared_ptr<MysqlPoolState> state_;
};
class MysqlSession {
 public:
  ~MysqlSession();
  MysqlSession(const MysqlSession&) = delete;
  MysqlSession& operator=(const MysqlSession&) = delete;
  Result Query(std::string_view sql, MysqlParams, MysqlRows&);
  Result QueryBound(std::string_view sql, std::span<const MysqlParam>, MysqlRows&);
  Result Write(std::string_view sql, MysqlParams = {}, uint64_t* affected = nullptr);
  // DDL and administrative statements may implicitly commit. Only a separate idle lease may run them.
  Result Admin(std::string_view sql);
  bool InTransaction() const noexcept;
  // Include this expression as the first column when a route and its authority must share a statement.
  static constexpr std::string_view kAuthoritySql =
      "CASE WHEN @@GLOBAL.read_only OR @@GLOBAL.super_read_only THEN 'read_only' "
      "WHEN @@GLOBAL.innodb_flush_log_at_trx_commit<>1 THEN 'redo_not_durable' "
      "WHEN @@GLOBAL.log_bin AND @@GLOBAL.sync_binlog<>1 THEN 'binlog_not_durable' ELSE 'primary' END";
  Result CheckAuthority();
  Result CheckAuthority(const MysqlRows&);
  // One fixed, transaction-local savepoint separates tentative MS changes from the final decision.
  Result Savepoint();
  Result RollbackToSavepoint();
  Result Begin();
  Result Commit();
  Result Rollback();
  void Discard() noexcept;

 private:
  friend class MysqlPool;
  struct Impl;
  explicit MysqlSession(std::unique_ptr<Impl>);
  Result Execute(std::string_view, std::span<const MysqlParam>, MysqlRows*, uint64_t*);
  std::unique_ptr<Impl> impl_;
};

struct MysqlColumn {
  std::string_view name, type;
  bool nullable = false;
  std::string_view extra{};
};
struct MysqlIndex {
  std::string_view name, columns;
  bool unique;
};
struct MysqlTable {
  std::string_view name, create_sql;
  std::span<const MysqlColumn> columns;
  std::span<const MysqlIndex> indexes;
};

class MysqlSchemaBackend final : public SchemaBackend {
 public:
  explicit MysqlSchemaBackend(MysqlSession& session) : session_(session) {}
  ~MysqlSchemaBackend() override;
  Result EnsureTable(const MysqlTable&);
  Result VerifyTable(const MysqlTable&);
  Result Lock(std::string_view component) override;
  Result Unlock() override;
  Result Version(std::string_view component, uint32_t& version) override;
  Result Publish(std::string_view component, uint32_t previous) override;

 private:
  MysqlSession& session_;
  std::string lock_;
};
}  // namespace kyte::metastore
