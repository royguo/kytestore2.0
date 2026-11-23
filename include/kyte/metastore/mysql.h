#pragma once

#include "kyte/metastore/options.h"
#include <initializer_list>
#include <memory>
#include <optional>
#include <variant>
#include <vector>

namespace kyte::metastore {
using MysqlParam = std::variant<std::nullptr_t, uint64_t, std::string_view>;
using MysqlParams = std::initializer_list<MysqlParam>;
using MysqlRows = std::vector<std::vector<std::optional<std::string>>>;
struct MysqlPoolState;
class MysqlSession;

// A lease pins a physical connection. Destruction rolls back unfinished transactions.
class MysqlPool {
 public:
  explicit MysqlPool(MetaStoreOptions options);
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
  Result Write(std::string_view sql, MysqlParams = {}, uint64_t* affected = nullptr);
  Result Begin();
  Result Commit();
  Result Rollback();
  void Discard() noexcept;
 private:
  friend class MysqlPool;
  struct Impl;
  explicit MysqlSession(std::unique_ptr<Impl>);
  Result Execute(std::string_view, MysqlParams, MysqlRows*, uint64_t*);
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
