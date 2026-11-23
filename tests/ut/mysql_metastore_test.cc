#include "kyte/metastore/mysql.h"
#include <cassert>
#include <iostream>

namespace kytestore::tests::mysql_metastore_driver {
using namespace kyte::metastore;
static void Require(const Result& result) {
  if (!result.ok()) std::cerr << result.message << '\n';
  assert(result.ok());
}
int Entry(int, char**) {
  MetaStoreOptions config;
  Require(MetaStoreOptions::FromEnvironment(config));
  config.pool_size = 2;
  config.pool_wait = std::chrono::milliseconds(25);
  MysqlPool pool(config);
  std::unique_ptr<MysqlSession> first, other, waiting;
  Require(pool.Acquire(first));
  Require(pool.Acquire(other));
  assert(pool.Acquire(waiting).code == Code::kBusy);
  MysqlSchemaBackend contender(*other);
  static constexpr MysqlColumn columns[] = {{"id","bigint unsigned"},{"value","varbinary(4096)",true}};
  static constexpr MysqlIndex indexes[] = {{"PRIMARY","id",true}};
  static constexpr MysqlTable table{"fixture",
    "CREATE TABLE IF NOT EXISTS fixture(id BIGINT UNSIGNED PRIMARY KEY,value VARBINARY(4096) NULL) ENGINE=InnoDB",
    columns,indexes};
  {
    MysqlSchemaBackend schema(*first);
    bool interrupt = true;
    const SchemaStep steps[] = {{[&] {
        auto r = schema.EnsureTable(table);
        if (r.ok() && interrupt) return Result{Code::kIoError,"interrupted after DDL"};
        return r;
      }, [&] { return schema.VerifyTable(table); }}};
    const SchemaPlan plan{"ut",steps};
    assert(SchemaManager::Check(schema,plan).code == Code::kConflict);
    Require(contender.Lock("ut"));
    assert(SchemaManager::Apply(schema,plan).code == Code::kBusy);
    Require(contender.Unlock());
    assert(SchemaManager::Apply(schema,plan).code == Code::kIoError);
    uint32_t version = 10;
    Require(schema.Version("ut",version));
    assert(version == 0);
    interrupt = false;
    Require(SchemaManager::Apply(schema,plan));
    Require(SchemaManager::Apply(schema,plan));
    Require(SchemaManager::Check(schema,plan));
    assert(SchemaManager::Check(contender, {"other",steps}).code == Code::kConflict);
    Require(SchemaManager::Apply(schema, {"other",steps}));
    Require(schema.Version("other",version));
    assert(version == 1);
  }
  std::string binary;
  for (unsigned i = 0; i < 1024; ++i) binary.push_back(static_cast<char>(i % 256));
  Require(first->Begin());
  Require(first->Write("INSERT INTO fixture VALUES(?,?)",{UINT64_MAX,std::string_view(binary)}));
  MysqlRows rows;
  Require(other->Query("SELECT id FROM fixture",{},rows));
  assert(rows.empty());
  Require(first->Commit());
  Require(other->Query("SELECT id,value FROM fixture",{},rows));
  assert(rows.size() == 1 && rows[0][0] == std::to_string(UINT64_MAX) && rows[0][1] == binary);
  Require(first->Begin());
  Require(first->Write("INSERT INTO fixture VALUES(?,?)",{uint64_t(1),nullptr}));
  assert(first->Write("INSERT INTO fixture VALUES(?,?)",{uint64_t(1),nullptr}).code == Code::kAlreadyExists);
  assert(!first->Commit().ok());
  Require(first->Rollback());
  Require(first->Begin());
  Require(first->Write("INSERT INTO fixture VALUES(1,NULL)"));
  first.reset(); // Returning a live transaction to the pool rolls it back.
  Require(pool.Acquire(first));
  Require(first->Query("SELECT value FROM fixture WHERE id=1",{},rows));
  assert(rows.empty());
  Require(first->Write("INSERT INTO fixture VALUES(1,NULL)"));
  Require(first->Query("SELECT value FROM fixture WHERE id=1",{},rows));
  assert(rows.size()==1 && !rows[0][0]);
  Require(first->Begin());
  Require(first->Query("SELECT CONNECTION_ID()",{},rows));
  Require(other->Write("KILL CONNECTION " + rows.at(0).at(0).value()));
  assert(first->Commit().code == Code::kOutcomeUnknown);
  first.reset();
  Require(pool.Acquire(first));
  Require(first->Write("ALTER TABLE fixture ADD INDEX redundant(value(4))"));
  assert(contender.VerifyTable(table).code == Code::kConflict);
  return 0;
}
}  // namespace kytestore::tests::mysql_metastore_driver
