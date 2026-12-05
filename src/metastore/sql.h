#pragma once

#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <variant>
#include <vector>

#include "metastore/options.h"

namespace kyte::metastore {
struct SqlBytes {
  std::string_view value;  // Exact binary SQL parameter or result bytes.
};
struct SqlByteArray {
  std::span<const std::string_view> values;  // Non-null byte strings borrowed through the PostgreSQL call.
};
using SqlParam = std::variant<std::nullptr_t, uint64_t, std::string_view, SqlBytes, SqlByteArray>;
using SqlParams = std::initializer_list<SqlParam>;
using SqlRows = std::vector<std::vector<std::optional<std::string>>>;

struct SqlKeyValue {
  std::string key;    // Exact bytes of the key within the batch's namespace.
  std::string value;  // Exact non-NULL value paired with this key, including an empty value.
};

// Construct once per INSERT form. All batches bind a namespace and paired binary keys and values.
struct SqlKeyValueStatement {
  SqlKeyValueStatement(std::string_view insert, std::string_view pg_suffix = {}, std::string_view mysql_suffix = {});
  const std::string postgres;        // Complete PostgreSQL statement with three typed parameter slots.
  const std::string mysql_values;    // MySQL INSERT through VALUES, before the first row placeholder.
  const std::string mysql_conflict;  // MySQL suffix after the last row, empty for insert-only writes.
};

enum class PoolIsolation { ReadCommitted, Serializable, Maintenance };

struct SqlPoolStats {
  uint64_t waits = 0;                   // Checkouts that found every connection occupied, including current waiters.
  uint64_t wait_us = 0;                 // Cumulative microseconds spent waiting for a slot by completed checkouts.
  uint64_t timeouts = 0;                // Checkouts whose slot deadline expired.
  uint64_t serialization_failures = 0;  // Statements definitively rejected by PostgreSQL with SQLSTATE 40001.
  uint64_t deadlocks = 0;               // Statements definitively rejected with SQLSTATE 40P01.
  unsigned active = 0;                  // Connections leased to callers or still opening.
  unsigned capacity = 0;                // Configured maximum connections. Zero means occupancy is unavailable.
  unsigned waiting = 0;                 // Checkouts currently blocked on a pool slot.
  unsigned peak_waiting = 0;            // Maximum simultaneous blocked checkouts since opening this pool.
};

// A lease pins one connection. An interrupted transaction is rolled back on release.
class SqlSession {
 public:
  enum class Isolation { SessionDefault, ReadCommittedWrite, Serializable, RepeatableRead };
  virtual ~SqlSession() = default;
  virtual bool Postgres() const noexcept = 0;
  Result Query(std::string_view sql, SqlParams params, SqlRows& rows) { return QueryBound(sql, params, rows); }
  Result Write(std::string_view sql, SqlParams params = {}, uint64_t* affected = nullptr) {
    return WriteBound(sql, params, affected);
  }
  virtual Result QueryBound(std::string_view, std::span<const SqlParam>, SqlRows&) = 0;
  // MS catalog range and point reads return only binary columns. libpq can receive their wire bytes directly.
  Result QueryBytes(std::string_view sql, SqlParams params, SqlRows& out) { return QueryBytesBound(sql, params, out); }
  virtual Result QueryBytesBound(std::string_view sql, std::span<const SqlParam> params, SqlRows& rows) {
    return QueryBound(sql, params, rows);
  }
  virtual Result WriteBound(std::string_view, std::span<const SqlParam>, uint64_t* affected = nullptr) = 0;
  // Run a data-modifying CTE on an explicit transaction. Its returned rows are provisional until commit.
  virtual Result WriteReturning(std::string_view, SqlParams, SqlRows&) {
    return {Code::kUnsupported, "transactional returning writes are unavailable"};
  }
  // Execute one atomic multi-row statement inside an open transaction. Empty batches have no side effects.
  virtual Result WriteKeyValues(const SqlKeyValueStatement&, uint64_t namespace_id, std::span<const SqlKeyValue>);
  // Invoke a trusted, transaction-local procedure on a fresh lease. Its single bool output is valid only after
  // autocommit acknowledgement. A disconnect following submission leaves the mutation outcome unknown.
  virtual Result CallAtomic(std::string_view, std::span<const SqlParam>, uint64_t, bool&) {
    return {Code::kUnsupported, "atomic procedure calls are unavailable"};
  }
  virtual Result Admin(std::string_view) = 0;
  virtual Result Savepoint() = 0;
  virtual Result RollbackToSavepoint() = 0;
  virtual Result Begin(Isolation isolation = Isolation::SessionDefault) = 0;
  virtual Result Commit() = 0;
  // The caller owns all SQL since checkout and guarantees transaction-local effects. A successful batch can
  // retain its prepared statements on the connection. Generic callers use Commit and receive a full session reset.
  virtual Result CommitTransactionLocal() { return Commit(); }
  virtual Result Rollback() = 0;
  virtual void Discard() noexcept = 0;
  virtual bool InTransaction() const noexcept = 0;
  virtual Result CheckAuthority() = 0;
  virtual Result CheckAuthority(const SqlRows&) = 0;
};
class SqlPool {
 public:
  using Isolation = PoolIsolation;
  class Driver {
   public:
    virtual ~Driver() = default;
    virtual Result Acquire(std::unique_ptr<SqlSession>&) = 0;
    virtual bool Saturated() const = 0;
    virtual SqlPoolStats Stats() const { return {}; }
  };
  explicit SqlPool(const MetaStoreOptions&, Isolation = Isolation::ReadCommitted);
  Result Acquire(std::unique_ptr<SqlSession>&);
  bool Saturated() const { return driver_ && driver_->Saturated(); }
  SqlPoolStats Stats() const { return driver_ ? driver_->Stats() : SqlPoolStats{}; }

 private:
  std::unique_ptr<Driver> driver_;
};

// Fixed expressions used in both engines' statements. Data values always use bound parameters.
class SqlDialect {
 public:
  explicit SqlDialect(bool postgres) : postgres(postgres) {}
  const bool postgres;
  std::string Authority() const;
  std::string Clock() const;
  std::string Id() const { return postgres ? "decode(?,'hex')" : "UNHEX(?)"; }
  std::string Hex(std::string_view column) const {
    return postgres ? "encode(" + std::string(column) + ",'hex')" : "LOWER(HEX(" + std::string(column) + "))";
  }
};

// Build each dialect once at the call site, including SQL composed from shared fragments.
class SqlStatement {
 public:
  template <class Builder>
  explicit SqlStatement(Builder build) : mysql_(build(SqlDialect(false))), postgres_(build(SqlDialect(true))) {}
  const std::string& For(const SqlSession& db) const { return db.Postgres() ? postgres_ : mysql_; }

 private:
  std::string mysql_, postgres_;
};
struct SqlColumn {
  std::string_view name;     // SQL column name.
  std::string_view type;     // Logical storage domain in MySQL type spelling, including width.
  bool nullable = false;     // Whether SQL NULL is permitted.
  std::string_view extra{};  // Additional information-schema attributes to verify.
};
struct SqlIndex {
  std::string_view name;                  // Logical index name. PRIMARY denotes the unique primary key.
  std::string_view columns;               // Indexed column names in key order.
  bool unique;                            // Whether the index enforces uniqueness.
  std::string_view postgres_predicate{};  // Canonical PostgreSQL WHERE expression, empty for a full index.
};
struct SqlTable {
  std::string_view name;               // Table name.
  std::string_view create_sql;         // MySQL DDL. PostgreSQL derives its DDL from the column and index contracts.
  std::span<const SqlColumn> columns;  // Expected column definitions.
  std::span<const SqlIndex> indexes;   // Expected index definitions.
};

class SqlSchemaBackend final : public SchemaBackend {
 public:
  explicit SqlSchemaBackend(SqlSession& session) : session_(session) {}
  ~SqlSchemaBackend() override;
  Result EnsureTable(const SqlTable&);
  Result VerifyTable(const SqlTable&);
  Result Lock(std::string_view component) override;
  Result Unlock() override;
  Result Version(std::string_view component, uint32_t& version) override;
  Result Publish(std::string_view component, uint32_t previous, uint32_t next) override;

 private:
  SqlSession& session_;
  std::string lock_;
};
}  // namespace kyte::metastore
