#include "schema.h"

#include <algorithm>

namespace kyte::metastore {
PgSchema::Column PgSchema::Describe(const SqlColumn& c) {
  const std::string name(c.name);
  if (c.extra == "auto_increment") return {"bigint", {}};
  if (c.type == "bigint unsigned")
    return {"numeric(20,0)", name + " >= 0::numeric AND " + name + " <= '18446744073709551615'::numeric"};
  if (c.type == "int unsigned") return {"bigint", name + " >= 0 AND " + name + " <= '4294967295'::bigint"};
  if (c.type == "smallint unsigned") return {"integer", name + " >= 0 AND " + name + " <= 65535"};
  if (c.type == "tinyint unsigned") return {"smallint", name + " >= 0 AND " + name + " <= 255"};
  if (c.type == "mediumblob") return {"bytea", "octet_length(" + name + ") <= 16777215"};
  const bool fixed = c.type.starts_with("binary(");
  if (fixed || c.type.starts_with("varbinary(")) {
    const auto open = c.type.find('(');
    auto length = c.type.substr(open + 1, c.type.size() - open - 2);
    return {"bytea", "octet_length(" + name + (fixed ? ") = " : ") <= ") + std::string(length)};
  }
  return {};
}
std::string PgSchema::IndexName(const SqlTable& table, const SqlIndex& index) {
  return std::string(table.name) + (index.name == "PRIMARY" ? "_pkey" : "_" + std::string(index.name));
}
Result PgSchema::Ensure(SqlSession& db, const SqlTable& table) {
  std::string create = "CREATE TABLE IF NOT EXISTS " + std::string(table.name) + "(";
  for (const auto& c : table.columns) {
    auto field = Describe(c);
    if (field.type.empty()) return {Code::kInvalidArgument, "unsupported PostgreSQL column contract"};
    create.append(c.name).append(" ").append(field.type);
    if (c.extra == "auto_increment") create += " GENERATED ALWAYS AS IDENTITY";
    if (!c.nullable) create += " NOT NULL";
    if (!field.check.empty()) create.append(" CHECK (").append(field.check).append(")");
    create += ',';
  }
  const auto pk = std::find_if(table.indexes.begin(), table.indexes.end(), [](auto i) { return i.name == "PRIMARY"; });
  if (pk == table.indexes.end()) return {Code::kInvalidArgument, "missing PostgreSQL primary key contract"};
  create.append("PRIMARY KEY(").append(pk->columns).append("))");
  auto status = db.Admin(create);
  for (const auto& i : table.indexes) {
    if (!status.ok() || i.name == "PRIMARY") continue;
    auto sql = std::string(i.unique ? "CREATE UNIQUE INDEX IF NOT EXISTS " : "CREATE INDEX IF NOT EXISTS ");
    sql.append(IndexName(table, i)).append(" ON ").append(table.name).append("(").append(i.columns).append(")");
    if (!i.postgres_predicate.empty()) sql.append(" WHERE ").append(i.postgres_predicate);
    status = db.Admin(sql);
  }
  return status.ok() ? Verify(db, table) : status;
}
Result PgSchema::Verify(SqlSession& db, const SqlTable& table) {
  const auto mismatch = [&](std::string_view part) {
    return Result{Code::kConflict,
                  "incompatible PostgreSQL table " + std::string(table.name) + " (" + std::string(part) + ")"};
  };
  SqlRows rows;
  // Reject temporary, unlogged and row-filtered tables. Identity, full-width unsigned limits and binary key length
  // checks are part of the storage contract. An unvalidated CHECK cannot vouch for already persisted values.
  auto status = db.Query(
      "SELECT a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,a.attidentity,"
      "COALESCE(pg_get_expr(c.conbin,c.conrelid,true),''),COALESCE(c.convalidated,true),a.attgenerated "
      "FROM pg_catalog.pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace "
      "JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum>0 AND NOT a.attisdropped "
      "LEFT JOIN pg_constraint c ON c.conrelid=t.oid AND c.contype='c' AND c.conkey=ARRAY[a.attnum] "
      "WHERE n.nspname=current_schema() AND t.relname=? AND t.relpersistence='p' AND t.relkind='r' "
      "AND NOT t.relrowsecurity ORDER BY a.attnum",
      {table.name}, rows);
  if (!status.ok()) return status;
  if (rows.size() != table.columns.size()) return mismatch("column count or persistence");
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto& c = table.columns[i];
    const auto field = Describe(c);
    if (rows[i].size() != 7 || rows[i][0] != c.name || rows[i][1] != field.type ||
        rows[i][2] != (c.nullable ? "0" : "1") || rows[i][3] != (c.extra.empty() ? "" : "a") ||
        rows[i][4] != field.check || rows[i][5] != "1" || rows[i][6] != "")
      return mismatch(c.name);
  }
  status = db.Query(
      "SELECT idx.relname,i.indisunique,i.indisprimary,"
      "array_to_string(ARRAY(SELECT a.attname FROM unnest(i.indkey) WITH ORDINALITY k(att,pos) "
      "JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=k.att ORDER BY k.pos),','),"
      "(i.indisvalid AND i.indisready AND i.indimmediate AND i.indexprs IS NULL "
      "AND i.indnkeyatts=i.indnatts AND am.amname='btree' AND NOT EXISTS("
      "SELECT 1 FROM unnest(i.indoption) o WHERE o<>0) AND NOT EXISTS("
      "SELECT 1 FROM unnest(i.indclass) k JOIN pg_opclass c ON c.oid=k WHERE NOT c.opcdefault)),"
      "COALESCE(pg_get_expr(i.indpred,i.indrelid,true),'') "
      "FROM pg_index i JOIN pg_class t ON t.oid=i.indrelid JOIN pg_namespace n ON n.oid=t.relnamespace "
      "JOIN pg_class idx ON idx.oid=i.indexrelid JOIN pg_am am ON am.oid=idx.relam "
      "WHERE n.nspname=current_schema() AND t.relname=?",
      {table.name}, rows);
  if (!status.ok()) return status;
  if (rows.size() != table.indexes.size()) return mismatch("index count");
  for (const auto& i : table.indexes) {
    if (std::none_of(rows.begin(), rows.end(), [&](const auto& r) {
          return r.size() == 6 && r[0] == IndexName(table, i) && r[1] == (i.unique ? "1" : "0") &&
                 r[2] == (i.name == "PRIMARY" ? "1" : "0") && r[3] == i.columns && r[4] == "1" &&
                 r[5] == i.postgres_predicate;
        }))
      return mismatch(i.name);
  }
  return {};
}
}  // namespace kyte::metastore
