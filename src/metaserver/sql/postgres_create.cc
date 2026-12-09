#include "postgres_create.h"

#include "metaserver/row_codec.h"
#include "metaserver/sql_store.h"

namespace kyte::meta::sql {
using namespace metastore;
// Installation and startup verification use the same operator-owned procedure and input signature.
static constexpr std::string_view kName = "public.kyte_ms_create_blob_v1";
static constexpr std::string_view kInputs = "numeric,bytea,bytea,bytea,bytea,bytea,bytea,bytea,bytea,numeric";

const std::string& PostgresCreate::Body() {
  static const auto body = [] {
    const auto guard =
        "  IF (" + SqlDialect(true).Authority() +
        ") <> 'primary' OR current_setting('transaction_isolation') <> 'serializable' THEN\n"
        "    RAISE EXCEPTION 'MS requires a durable writable serializable primary' USING ERRCODE='55000';\n"
        "  END IF;\n";
    return "DECLARE v integer; affected bigint; tab text; idx text; sch text;\nBEGIN\n" + guard +
           "  SELECT version INTO v FROM public.kyte_schema_versions WHERE component='metaserver' FOR SHARE;\n"
           "  IF v IS DISTINCT FROM " +
           std::to_string(SqlMetadataStore::kPostgresSchemaVersion) +
           " THEN RAISE EXCEPTION 'incompatible MS schema' USING ERRCODE='55000'; END IF;\n"
           "  INSERT INTO public.ms_records(cluster_id,record_key,body) VALUES\n"
           "    ($1,$2,$3),($1,$4,$5),($1,$6,$7),($1,$8,$9);\n"
           "  GET DIAGNOSTICS affected=ROW_COUNT;\n"
           "  IF affected <> 4 THEN RAISE EXCEPTION 'incomplete CreateBlob insert' USING ERRCODE='XX001'; END IF;\n" +
           guard +
           "  IF extract(epoch FROM clock_timestamp()-statement_timestamp())*1000000 >= $10 THEN\n"
           "    RAISE EXCEPTION 'CreateBlob budget expired before commit' USING ERRCODE='57014';\n"
           "  END IF;\n"
           "  inserted := true;\n"
           "EXCEPTION WHEN unique_violation THEN\n"
           "  GET STACKED DIAGNOSTICS tab=TABLE_NAME, idx=CONSTRAINT_NAME, sch=SCHEMA_NAME;\n"
           "  IF (sch,tab,idx) IS DISTINCT FROM ('public','ms_records','ms_records_pkey') THEN\n"
           "    RAISE EXCEPTION 'unexpected CreateBlob unique constraint' USING ERRCODE='XX001';\n"
           "  END IF;\n"
           "  inserted := false;\nEND";
  }();
  return body;
}

Result PostgresCreate::Install(SqlSession& db) {
  return db.Admin("CREATE OR REPLACE PROCEDURE " + std::string(kName) + "(" + std::string(kInputs) +
                  ",OUT inserted boolean) "
                  "LANGUAGE plpgsql SECURITY INVOKER SET search_path=pg_catalog AS $kyte$" +
                  Body() + "$kyte$");
}
Result PostgresCreate::Verify(SqlSession& db) {
  SqlRows rows;
  const auto signature = std::string(kName) + "(" + std::string(kInputs) + ")";
  auto status = db.Query(
      "SELECT p.prokind='p' AND l.lanname='plpgsql' AND NOT p.prosecdef AND p.prosrc=? "
      "AND has_function_privilege(p.oid,'EXECUTE') AND p.proconfig=ARRAY['search_path=pg_catalog'] "
      "AND p.proargmodes='{i,i,i,i,i,i,i,i,i,i,o}'::\"char\"[] "
      "AND p.proallargtypes[11]='boolean'::regtype "
      "FROM pg_proc p JOIN pg_language l ON l.oid=p.prolang WHERE p.oid=to_regprocedure(?)",
      {Body(), signature}, rows);
  if (status.ok() && (rows.size() != 1 || rows.front().size() != 1 || rows.front()[0] != "1"))
    return {Code::kConflict, "incompatible PostgreSQL CreateBlob procedure"};
  return status;
}
Result PostgresCreate::Insert(SqlSession& db, uint64_t cluster_id, const BlobCreateRows& rows,
                              const v2::local::IoDeadline& deadline, bool& inserted) {
  static const auto call = "CALL " + std::string(kName) + "(?,?,?,?,?,?,?,?,?,?,NULL)";
  std::array<std::string, 8> bytes;
  std::array<SqlParam, 10> params;
  params.front() = cluster_id;
  size_t i = 0;
  for (const auto* row : {&rows.operation, &rows.name, &rows.blob, &rows.alias}) {
    bytes[i] = RowCodec::Key(row->first);
    bytes[i + 1] = RowCodec::Encode(cluster_id, bytes[i], row->second);
    params[i + 1] = SqlBytes{bytes[i]};
    params[i + 2] = SqlBytes{bytes[i + 1]};
    i += 2;
  }
  const auto remaining = deadline.Remaining();
  params.back() = remaining;
  return db.CallAtomic(call, params, remaining, inserted);
}
}  // namespace kyte::meta::sql
