#include <cassert>

#include "ut/common/scripted_sql.h"

namespace kytestore::tests::postgres_catalog_contract {
void Run();
}
namespace kytestore::tests::schema_response {
using namespace kyte::metastore;
using scripted_sql::Session;
static constexpr SqlColumn columns[] = {{"id", "bigint unsigned", false, "auto_increment"}, {"v", "binary(8)", true}};
static constexpr SqlIndex indexes[] = {{"PRIMARY", "id", true}, {"by_v", "v", false, "v IS NOT NULL"}};
static constexpr SqlTable table{"items", "CREATE TABLE items", columns, indexes};
static const SqlRows pg_columns{{"id", "bigint", "1", "a", "", "1", ""},
                                {"v", "bytea", "0", "", "octet_length(v) = 8", "1", ""}};
static const SqlRows pg_indexes{{"items_by_v", "0", "0", "v", "1", "v IS NOT NULL"},
                                {"items_pkey", "1", "1", "id", "1", ""}};
static const SqlRows my_columns{{"id", "bigint unsigned", "NO", "auto_increment"}, {"v", "binary(8)", "YES", ""}};
static const SqlRows my_indexes{{"by_v", "1", "v", "0"}, {"PRIMARY", "0", "id", "0"}};

static void Tables(bool pg) {
  Session db(pg);
  SqlSchemaBackend schema(db);
  const auto& cols = pg ? pg_columns : my_columns;
  const auto& keys = pg ? pg_indexes : my_indexes;
  const auto col_query = pg ? "pg_attribute" : "information_schema.columns";
  const auto idx_query = pg ? "pg_index" : "information_schema.statistics";
  auto engine = [&] {
    if (!pg) db.Expect("information_schema.tables", {{"InnoDB"}});
  };
  if (pg) {
    db.Expect("GENERATED ALWAYS AS IDENTITY");
    db.Expect("ON items(v) WHERE v IS NOT NULL");
  } else
    db.Expect(table.create_sql);
  engine();
  db.Expect(col_query, cols);
  db.Expect(idx_query, keys);
  assert(schema.EnsureTable(table).ok());
  for (size_t col = 0; col <= cols[0].size(); ++col) {
    auto bad = cols;
    if (col == bad[0].size())
      bad[0].emplace_back("unexpected");
    else
      bad[0][col].reset();
    engine();
    db.Expect(col_query, bad);
    assert(schema.VerifyTable(table).code == Code::kConflict);
  }
  for (size_t col = 0; col <= keys[0].size(); ++col) {
    auto bad = keys;
    if (col == bad[0].size())
      bad[0].clear();
    else
      bad[0][col].reset();
    engine();
    db.Expect(col_query, cols);
    db.Expect(idx_query, bad);
    assert(schema.VerifyTable(table).code == Code::kConflict);
  }
  engine();
  db.Expect(col_query, {});
  assert(schema.VerifyTable(table).code == Code::kConflict);
  engine();
  db.Expect(col_query, cols);
  db.Expect(idx_query, {});
  assert(schema.VerifyTable(table).code == Code::kConflict);
  if (!pg) {
    db.Expect("information_schema.tables", {{"MyISAM"}});
    assert(schema.VerifyTable(table).code == Code::kConflict);
  }
}
static void LockReceipt(bool pg) {
  const auto acquire = pg ? "pg_try_advisory_lock" : "GET_LOCK";
  const auto release = pg ? "pg_advisory_unlock" : "RELEASE_LOCK";
  for (const SqlRows& bad : std::vector<SqlRows>{{},
                                                 {std::vector<std::optional<std::string>>{}},
                                                 {{std::nullopt}},
                                                 {{"1", "extra"}},
                                                 {{"unexpected"}},
                                                 {{"1"}, {"1"}}}) {
    Session db(pg);
    SqlSchemaBackend schema(db);
    if (!pg) db.Expect("SHA2", {{"name"}});
    db.Expect(acquire, bad);
    assert(schema.Lock("test").code == Code::kProtocolError && db.discarded);
    assert(schema.Unlock().code == Code::kConflict);
  }
  Session db(pg);
  SqlSchemaBackend schema(db);
  auto name = [&] {
    if (!pg) db.Expect("SHA2", {{"name"}});
  };
  name();
  db.Expect(acquire, {{"0"}});
  assert(schema.Lock("test").code == Code::kBusy && !db.discarded);
  assert(schema.Publish("test", 1, 2).code == Code::kConflict);
  name();
  db.Expect(acquire, {{"1"}});
  assert(schema.Lock("test").ok() && schema.Lock("test").code == Code::kConflict);
  db.Expect("UPDATE kyte_schema_versions", {}, {}, 0);
  assert(schema.Publish("test", 1, 2).code == Code::kConflict);
  db.Expect("UPDATE kyte_schema_versions");
  assert(schema.Publish("test", 1, 2).ok());
  assert(schema.Publish("test", 1, 3).code == Code::kInvalidArgument);
  db.Expect(release, {{"0"}});
  assert(schema.Unlock().code == Code::kConflict && db.discarded);
}
int Entry(int, char**) {
  postgres_catalog_contract::Run();
  for (bool pg : {true, false}) {
    Tables(pg);
    LockReceipt(pg);
    if (!pg) {
      for (const auto& rows : std::vector<SqlRows>{{}, {{std::nullopt}}, {{""}}, {{"name", "extra"}}}) {
        Session db(false);
        SqlSchemaBackend schema(db);
        db.Expect("SHA2", rows);
        assert(schema.Lock("ms").code == Code::kProtocolError && !db.discarded);
      }
    }
  }
  return 0;
}
}  // namespace kytestore::tests::schema_response
