#include <array>

#include "catalog_tasks.h"
#include "common/system_util.h"
#include "common/text.h"
#include "metaserver/metadata_gc.h"
#include "metaserver/record_format.h"
#include "metaserver/row_codec.h"
#include "status.h"

namespace kyte::meta::sql {
using metastore::SqlByteArray;
using metastore::SqlBytes;
using metastore::SqlRows;
using metastore::SqlSession;

bool CatalogTasks::CloseIdleSession(SqlSession& db, uint64_t cluster_id, uint64_t id, const SessionRecord& closed) {
  const auto key = RowCodec::Key({Table::Session, id});
  const auto body = RowCodec::Encode(cluster_id, key, closed);
  const auto low = RowCodec::Key({Table::OwnerBlob, id}), high = RowCodec::Key({Table::OwnerBlob, id, UINT64_MAX});
  // OpenWrite holds the same Session row before attaching any Blob. Its latest committed owner is
  // visible to this statement. Transfer exactly the expiry entry belonging to the final grant.
  constexpr std::string_view sql =
      "WITH idle AS (UPDATE ms_records SET body=? WHERE cluster_id=? AND record_key=? AND NOT EXISTS "
      "(SELECT 1 FROM ms_records WHERE cluster_id=? AND record_key BETWEEN ? AND ?) RETURNING cluster_id),"
      "moved AS (DELETE FROM ms_task_catalog_maintenance t USING idle WHERE t.cluster_id=idle.cluster_id "
      "AND t.action=? AND t.owner_id=? AND t.subject_id=0 AND t.available_at_us=? "
      "RETURNING t.cluster_id,t.owner_id,t.available_at_us),"
      "queued AS (INSERT INTO ms_task_gc(cluster_id,object_kind,object_id,available_at_us,progress) "
      "SELECT cluster_id,?,owner_id,available_at_us,? FROM moved RETURNING object_id) "
      "SELECT (SELECT count(*) FROM idle),(SELECT count(*) FROM queued)";
  SqlRows rows;
  Require(
      db.WriteReturning(sql,
                        {SqlBytes{body}, cluster_id, SqlBytes{key}, cluster_id, SqlBytes{low}, SqlBytes{high},
                         uint64_t(Table::SessionExpiry), id, closed.expires, uint64_t(Table::Session), closed.renew_sn},
                        rows));
  if (rows.size() != 1 || rows[0].size() != 2 || rows[0][0] != rows[0][1]) RecordFormat::Invalid();
  if (rows[0][0] == "1") return true;
  if (rows[0][0] != "0") RecordFormat::Invalid();
  return false;
}

std::vector<uint64_t> CatalogTasks::CollectIdleSessions(SqlSession& db, uint64_t cluster_id, uint64_t now,
                                                        const StorePage& due) {
  if (due.size() > MetadataGc::kSessionBatch) RecordFormat::Invalid();
  enum Column { Key, Body, FirstOwner, LastOwner, Columns };
  std::vector<std::array<std::string, Columns>> storage;
  storage.reserve(due.size());  // The binary array views borrow these strings until the query completes.
  std::array<std::vector<std::string_view>, Columns> columns;
  std::string ids, deadlines;
  for (const auto& [job, hint] : due) {
    if (job.table != Table::GcDue || job.name.size() != 1 || !job.index || job.owner > now) RecordFormat::Invalid();
    if (job.name.front() != char(Table::Session)) continue;
    const auto id = job.index;
    auto& row = storage.emplace_back();
    row[Key] = RowCodec::Key({Table::Session, id});
    row[Body] = RowCodec::Encode(cluster_id, row[Key], SessionRecord{job.owner, std::get<uint64_t>(hint), true});
    row[FirstOwner] = RowCodec::Key({Table::OwnerBlob, id});
    row[LastOwner] = RowCodec::Key({Table::OwnerBlob, id, UINT64_MAX});
    for (size_t i = 0; i < Columns; ++i) columns[i].emplace_back(row[i]);
    ids += ids.empty() ? '{' : ',';
    deadlines += deadlines.empty() ? '{' : ',';
    kytestore::text::AppendDecimal(ids, id);
    kytestore::text::AppendDecimal(deadlines, job.owner);
  }
  if (storage.empty()) return {};
  ids += '}';
  deadlines += '}';
  // The CRC-bound Session body must match the closed grant byte for byte. A different body, a live
  // owner or a locked row stays on the ordinary GC path. Assert that both deletes reached storage
  // before returning identities for the transaction's post-commit removal log. The row locks pin each
  // ctid for this statement. The lateral limit binds each probe to one unique input key even before
  // PostgreSQL has analyzed a growing catalog. The first owner key proves the Session is still held.
  // Both DELETEs are subsets of the same unique ready rows.
  constexpr std::string_view sql =
      "WITH ready AS MATERIALIZED (SELECT w.id AS object_id,r.job_tid,r.session_tid FROM "
      "unnest(?::numeric[],?::numeric[],?::bytea[],?::bytea[],?::bytea[],?::bytea[]) "
      "AS w(id,due,key,body,lo,hi) CROSS JOIN LATERAL (SELECT t.ctid AS job_tid,s.ctid AS session_tid "
      "FROM ms_task_gc t JOIN ms_records s ON s.cluster_id=t.cluster_id AND s.record_key=w.key "
      "AND s.body=w.body WHERE t.cluster_id=? AND t.object_kind=? AND t.object_id=w.id "
      "AND t.available_at_us=w.due AND (SELECT 1 FROM ms_records o WHERE o.cluster_id=t.cluster_id "
      "AND o.record_key BETWEEN w.lo AND w.hi ORDER BY o.record_key LIMIT 1) IS NULL "
      "LIMIT 1 FOR UPDATE OF t,s SKIP LOCKED) r),"
      "removed AS (DELETE FROM ms_records WHERE ctid=ANY(ARRAY(SELECT session_tid FROM ready)) RETURNING 1),"
      "finished AS (DELETE FROM ms_task_gc WHERE ctid=ANY(ARRAY(SELECT job_tid FROM ready)) RETURNING 1) "
      "SELECT object_id FROM ready UNION ALL SELECT NULL::numeric WHERE "
      "(SELECT count(*) FROM removed)<>(SELECT count(*) FROM ready) OR "
      "(SELECT count(*) FROM finished)<>(SELECT count(*) FROM ready)";
  SqlRows rows;
  Require(db.WriteReturning(
      sql,
      {ids, deadlines, SqlByteArray{columns[Key]}, SqlByteArray{columns[Body]}, SqlByteArray{columns[FirstOwner]},
       SqlByteArray{columns[LastOwner]}, cluster_id, uint64_t(Table::Session)},
      rows));
  std::vector<uint64_t> collected;
  collected.reserve(rows.size());
  for (const auto& row : rows) {
    uint64_t id;
    if (row.size() != 1 || !row.front() || !kytestore::SystemUtil::ParseUnsigned(*row.front(), id) || !id)
      RecordFormat::Invalid();
    collected.push_back(id);
  }
  return collected;
}
}  // namespace kyte::meta::sql
