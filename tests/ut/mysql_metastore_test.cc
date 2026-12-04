#include <cassert>
#include <iostream>

#include "kyte/metastore/mysql.h"

namespace kytestore::tests::mysql_metastore_driver {
using namespace kyte::metastore;
static void Require(const Result& result) {
  if (!result.ok()) std::cerr << result.message << '\n';
  assert(result.ok());
}

static void SavepointAndSnapshot(MysqlSession& writer, MysqlSession& reader) {
  SqlRows rows;
  assert(writer.Savepoint().code == Code::kConflict && writer.RollbackToSavepoint().code == Code::kConflict);
  Require(writer.Begin());
  Require(writer.Write("INSERT INTO fixture VALUES(10,?)", {SqlBytes{""}}));
  Require(writer.Savepoint());
  Require(writer.Write("INSERT INTO fixture VALUES(11,NULL)"));
  Require(writer.Write("UPDATE fixture SET value=NULL WHERE id=10"));
  Require(writer.RollbackToSavepoint());
  Require(reader.Query("SELECT id FROM fixture WHERE id IN (10,11)", {}, rows));
  assert(rows.empty());
  Require(writer.Commit());

  // A map reader must see the same committed bytes throughout its transaction while the publisher makes progress.
  Require(reader.Begin(MysqlSession::Isolation::RepeatableRead));
  constexpr std::string_view select = "SELECT value FROM fixture WHERE id IN (10,11) ORDER BY id";
  Require(reader.Query(select, {}, rows));
  assert(rows.size() == 1 && rows.front().front() == "");
  Require(writer.Begin());
  Require(writer.Write("UPDATE fixture SET value=NULL WHERE id=10"));
  Require(writer.Write("INSERT INTO fixture VALUES(11,?)", {SqlBytes{"next"}}));
  Require(writer.Commit());
  Require(reader.Query(select, {}, rows));
  assert(rows.size() == 1 && rows.front().front() == "");
  Require(reader.Commit());
  Require(reader.Query(select, {}, rows));
  assert(rows.size() == 2 && !rows[0][0] && rows[1][0] == "next");
}

int Entry(int, char**) {
  MetaStoreOptions config;
  Require(MetaStoreOptions::FromEnvironment(config));
  config.pool_size = 2;
  config.pool_wait = std::chrono::milliseconds(25);
  {
    MysqlPool committed(config);
    std::unique_ptr<MysqlSession> reader;
    Require(committed.Acquire(reader));
    SqlRows settings;
    Require(reader->Query("SELECT @@session.transaction_isolation,@@session.autocommit", {}, settings));
    assert(settings.size() == 1 && settings[0][0] == "READ-COMMITTED" && settings[0][1] == "1");
    Require(reader->Query("SELECT @kyte_test_value:=7,GET_LOCK(CONCAT(DATABASE(),'/lease'),0)", {}, settings));
    assert(settings[0][1] == "1");
    assert(reader->Write("SET SESSION autocommit=0").code == Code::kInvalidArgument);
    reader.reset();
    MysqlPool independent(config);
    std::unique_ptr<MysqlSession> observer;
    Require(independent.Acquire(observer));
    Require(observer->Query("SELECT IS_FREE_LOCK(CONCAT(DATABASE(),'/lease'))", {}, settings));
    assert(settings[0][0] == "1");  // A different pool can proceed while the original connection sits idle.
    Require(committed.Acquire(reader));
    Require(reader->Query("SELECT @kyte_test_value,IS_FREE_LOCK(CONCAT(DATABASE(),'/lease')),@@session.autocommit", {},
                          settings));
    assert(!settings[0][0] && settings[0][1] == "1" && settings[0][2] == "1");
  }
  {
    MysqlPool serial(config, MysqlPool::Isolation::Serializable);
    std::unique_ptr<MysqlSession> db;
    Require(serial.Acquire(db));
    SqlRows settings;
    Require(db->Query("SELECT @@session.transaction_isolation", {}, settings));
    assert(settings[0][0] == "SERIALIZABLE");
  }
  MysqlPool pool(config);
  std::unique_ptr<MysqlSession> first, other, waiting;
  Require(pool.Acquire(first));
  Require(pool.Acquire(other));
  assert(pool.Acquire(waiting).code == Code::kBusy);
  SqlSchemaBackend contender(*other);
  static constexpr SqlColumn columns[] = {{"id", "bigint unsigned"}, {"value", "varbinary(4096)", true}};
  static constexpr SqlIndex indexes[] = {{"PRIMARY", "id", true}};
  static constexpr SqlTable table{
      "fixture",
      "CREATE TABLE IF NOT EXISTS fixture(id BIGINT UNSIGNED PRIMARY KEY,value VARBINARY(4096) NULL) ENGINE=InnoDB",
      columns, indexes};
  {
    SqlSchemaBackend schema(*first);
    bool interrupt = true;
    const SchemaStep steps[] = {{[&] {
                                   auto r = schema.EnsureTable(table);
                                   if (r.ok() && interrupt) return Result{Code::kIoError, "interrupted after DDL"};
                                   return r;
                                 },
                                 [&] { return schema.VerifyTable(table); }}};
    const SchemaPlan plan{"ut", steps};
    assert(SchemaManager::Check(schema, plan).code == Code::kConflict);
    Require(contender.Lock("ut"));
    assert(SchemaManager::Apply(schema, plan).code == Code::kBusy);
    Require(contender.Unlock());
    assert(SchemaManager::Apply(schema, plan).code == Code::kIoError);
    uint32_t version = 10;
    Require(schema.Version("ut", version));
    assert(version == 0);
    interrupt = false;
    Require(SchemaManager::Apply(schema, plan));
    Require(SchemaManager::Apply(schema, plan));
    Require(SchemaManager::Check(schema, plan));
    assert(SchemaManager::Check(contender, {"other", steps}).code == Code::kConflict);
    Require(SchemaManager::Apply(schema, {"other", steps}));
    Require(schema.Version("other", version));
    assert(version == 1);
  }
  std::string binary;
  for (unsigned i = 0; i < 1024; ++i) binary.push_back(static_cast<char>(i % 256));
  Require(first->Begin());
  Require(first->Write("INSERT INTO fixture VALUES(?,?)", {UINT64_MAX, std::string_view(binary)}));
  SqlRows rows;
  Require(other->Query("SELECT id FROM fixture", {}, rows));
  assert(rows.empty());
  Require(first->Commit());
  Require(first->Begin());
  Require(first->Write("INSERT INTO fixture VALUES(99,NULL)"));
  SqlSchemaBackend migration(*first);
  assert(migration.EnsureTable(table).code == Code::kConflict);
  assert(migration.Lock("ut").code == Code::kConflict);
  assert(first->Write("ALTER TABLE fixture ADD COLUMN leaked INT").code == Code::kInvalidArgument);
  Require(first->Rollback());
  Require(other->Query("SELECT id FROM fixture WHERE id=99", {}, rows));
  assert(rows.empty());
  std::string too_large(4097, 'x');
  assert(first->Write("INSERT INTO fixture VALUES(98,?)", {SqlBytes{too_large}}).code == Code::kInvalidArgument);
  Require(other->Query("SELECT id FROM fixture WHERE id=98", {}, rows));
  assert(rows.empty());
  Require(other->Query("SELECT id,value FROM fixture", {}, rows));
  assert(rows.size() == 1 && rows[0][0] == std::to_string(UINT64_MAX) && rows[0][1] == binary);
  Require(first->Begin());
  Require(first->Write("INSERT INTO fixture VALUES(?,?)", {uint64_t(1), nullptr}));
  assert(first->Write("INSERT INTO fixture VALUES(?,?)", {uint64_t(1), nullptr}).code == Code::kAlreadyExists);
  assert(!first->Commit().ok());
  Require(first->Rollback());
  Require(first->Begin());
  Require(first->Write("INSERT INTO fixture VALUES(1,NULL)"));
  first.reset();  // Returning a live transaction to the pool rolls it back.
  Require(pool.Acquire(first));
  Require(first->Query("SELECT value FROM fixture WHERE id=1", {}, rows));
  assert(rows.empty());
  Require(first->Write("INSERT INTO fixture VALUES(1,NULL)"));
  Require(first->Query("SELECT value FROM fixture WHERE id=1", {}, rows));
  assert(rows.size() == 1 && !rows[0][0]);
  SavepointAndSnapshot(*first, *other);
  Require(first->Begin());
  Require(first->Write("INSERT INTO fixture VALUES(12,NULL)"));
  Require(first->Query("SELECT CONNECTION_ID()", {}, rows));
  Require(other->Admin("KILL CONNECTION " + rows.at(0).at(0).value()));
  assert(first->Commit().code == Code::kOutcomeUnknown);
  first.reset();
  Require(pool.Acquire(first));
  Require(first->Query("SELECT id FROM fixture WHERE id=12", {}, rows));
  assert(rows.empty());  // This test kills the connection before the caller attempts COMMIT.
  Require(first->Admin("ALTER TABLE fixture ADD INDEX redundant(value(4))"));
  assert(contender.VerifyTable(table).code == Code::kConflict);
  return 0;
}
}  // namespace kytestore::tests::mysql_metastore_driver
