#pragma once

#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <variant>
#include <vector>

#include "kyte/metastore/sql.h"

namespace kyte::metastore {
struct MysqlPoolState;
class MysqlSession;

// A lease pins a physical connection. Destruction rolls back unfinished transactions.
class MysqlPool final : public SqlPool::Driver {
 public:
  using Isolation = PoolIsolation;
  explicit MysqlPool(MetaStoreOptions options, Isolation isolation = Isolation::ReadCommitted);
  ~MysqlPool();
  MysqlPool(const MysqlPool&) = delete;
  MysqlPool& operator=(const MysqlPool&) = delete;
  Result Acquire(std::unique_ptr<MysqlSession>&);
  Result Acquire(std::unique_ptr<SqlSession>& out) override;
  bool Saturated() const override;

 private:
  std::shared_ptr<MysqlPoolState> state_;
};
class MysqlSession final : public SqlSession {
 public:
  ~MysqlSession() override;
  bool Postgres() const noexcept override { return false; }
  MysqlSession(const MysqlSession&) = delete;
  MysqlSession& operator=(const MysqlSession&) = delete;
  Result QueryBound(std::string_view sql, std::span<const SqlParam>, SqlRows&) override;
  Result WriteBound(std::string_view sql, std::span<const SqlParam>, uint64_t* affected = nullptr) override;
  // DDL and administrative statements may implicitly commit. Only a separate idle lease may run them.
  Result Admin(std::string_view sql) override;
  bool InTransaction() const noexcept override;
  Result CheckAuthority() override;
  Result CheckAuthority(const SqlRows&) override;
  // One fixed, transaction-local savepoint separates tentative MS changes from the final decision.
  Result Savepoint() override;
  Result RollbackToSavepoint() override;
  // Overrides the isolation of one transaction. The pooled connection retains its configured default.
  // ReadCommittedWrite falls back to serializable on a primary using statement-only binary logging.
  Result Begin(bool serializable_once = false);
  Result Begin(Isolation) override;
  Result Commit() override;
  Result Rollback() override;
  void Discard() noexcept override;

 private:
  friend class MysqlPool;
  struct Impl;
  explicit MysqlSession(std::unique_ptr<Impl>);
  Result Execute(std::string_view, std::span<const SqlParam>, SqlRows*, uint64_t*);
  std::unique_ptr<Impl> impl_;
};

}  // namespace kyte::metastore
