#include "physical_tasks.h"

#include <algorithm>

#include "common/system_util.h"
#include "common/text.h"
#include "metaserver/group_claim_policy.h"
#include "metaserver/metadata_gc.h"
#include "metaserver/record_format.h"
#include "status.h"

namespace kyte::meta::sql {
using metastore::SqlByteArray;
using metastore::SqlBytes;
using metastore::SqlParam;
using metastore::SqlRows;

static constexpr metastore::SqlColumn kColumns[]{{"cluster_id", "bigint unsigned"},
                                                 {"task_id", "bigint unsigned"},
                                                 {"blob_id", "bigint unsigned"},
                                                 {"group_id", "bigint unsigned"},
                                                 {"action", "tinyint unsigned"},
                                                 {"decision_revision", "bigint unsigned"},
                                                 {"placement_revision", "bigint unsigned"},
                                                 {"unit_id", "bigint unsigned"},
                                                 {"slot", "smallint unsigned"},
                                                 {"node_id", "varbinary(255)"},
                                                 {"disk_id", "varbinary(32)"},
                                                 {"unique_id", "bigint unsigned"},
                                                 {"available_at_us", "bigint unsigned", true},
                                                 {"claim_generation", "bigint unsigned"},
                                                 {"claim_owner", "varbinary(255)"},
                                                 {"failure_count", "int unsigned"},
                                                 {"last_error", "int unsigned"},
                                                 {"target_failed_since_us", "bigint unsigned"},
                                                 {"claim_bucket", "tinyint unsigned"},
                                                 {"awaiting_reconciliation", "tinyint unsigned"},
                                                 {"payload", "mediumblob"}};
static constexpr metastore::SqlIndex kIndexes[]{
    {"PRIMARY", "cluster_id,task_id", true},
    {"due", "cluster_id,available_at_us,task_id", false, "available_at_us IS NOT NULL"},
    {"group_due", "cluster_id,claim_bucket,available_at_us,task_id", false, "available_at_us IS NOT NULL"},
    {"group", "cluster_id,blob_id,group_id,task_id", false},
    {"disk_groups", "cluster_id,disk_id,group_id", false}};
static constexpr metastore::SqlTable kTable{"ms_task_chunk_lifecycle", "", kColumns, kIndexes};

// Column positions in the bounded task result and column-wise INSERT. The enclosing transaction supplies cluster_id.
enum TaskColumn : size_t {
  kTaskId,
  kBlobId,
  kGroupId,
  kAction,
  kDecision,
  kPlacement,
  kUnitId,
  kSlot,
  kNodeId,
  kDiskId,
  kUid,
  kAvailableAt,
  kGeneration,
  kOwner,
  kFailures,
  kLastError,
  kFailedSince,
  kBucket,
  kReconcile,
  kPayload,
  kTaskColumns
};
static_assert(kTaskColumns + 1 == std::size(kColumns));

const metastore::SqlTable& PhysicalTasks::Schema() { return kTable; }

static const std::string& TaskColumns() {
  static const auto columns = [] {
    std::string out;
    for (const auto& c : std::span(kColumns).subspan(1)) {
      if (!out.empty()) out += ',';
      out += c.name;
    }
    return out;
  }();
  return columns;
}

static uint64_t Number(const std::optional<std::string>& field) {
  uint64_t value;
  if (!field || !kytestore::SystemUtil::ParseUnsigned(*field, value)) RecordFormat::Invalid();
  return value;
}

std::vector<uint64_t> PhysicalTasks::DiskGroups(std::span<const std::string_view> disks, uint64_t after,
                                                uint64_t ceiling, size_t limit) const {
  // Limit each disk index walk before combining candidates. Historical and repeated tickets are not binding authority.
  static constexpr std::string_view sql =
      "SELECT DISTINCT hits.group_id FROM unnest(?::bytea[]) AS target(id) CROSS JOIN LATERAL "
      "(SELECT DISTINCT t.group_id FROM ms_task_chunk_lifecycle t WHERE t.cluster_id=? AND t.disk_id=target.id "
      "AND t.group_id>? AND t.group_id<=? ORDER BY t.group_id LIMIT ?) hits ORDER BY hits.group_id LIMIT ?";
  SqlRows rows;
  Require(db_.Query(sql, {SqlByteArray{disks}, cluster_id_, after, ceiling, uint64_t(limit), uint64_t(limit)}, rows));
  std::vector<uint64_t> ids;
  ids.reserve(rows.size());
  for (const auto& row : rows) ids.push_back(Number(row.at(0)));
  return ids;
}
uint64_t PhysicalTasks::MemberId(const StoreKey& key) {
  if (key.name.empty()) return 0;
  if (key.name.size() != 8) RecordFormat::Invalid();
  uint64_t n = 0;
  for (unsigned char byte : key.name) n = (n << 8) | byte;
  return n;
}

bool PhysicalTasks::IsProjection(const StoreKey& key) {
  return key.table == Table::Ready || (key.table == Table::GcMember && MemberId(key) != 0);
}

std::string_view PhysicalTasks::Lock(bool skip_busy) const {
  using Access = MetadataStore::Access;
  if (skip_busy) return " FOR UPDATE SKIP LOCKED";
  if (access_ == Access::GcWrite || access_ == Access::CatalogMaintenance) return " FOR UPDATE NOWAIT";
  if (MetadataStore::Writable(access_)) return " FOR UPDATE";
  if (access_ == Access::ReadMap || access_ == Access::GcRead) return {};
  return " FOR SHARE";
}

// The payload contains only the non-scalar execution inputs. Its checksum also binds the physical authority
// columns, so changing either the target incarnation or the decision cannot redirect an otherwise valid payload.
static uint32_t TaskChecksum(uint64_t cluster_id, const ReplicaWork& w, ReplicaWork::Kind action,
                             std::string_view payload) {
  RowWriter authority;
  const auto& s = w.target.replica;
  authority(w.ticket.task_id, w.blob.low, w.target.chunk.chunk_id, w.ticket.decision_revision,
            w.target.chunk.placement_revision, s.unit_chunk_id, s.slot, s.target, s.unique_id, action);
  return RecordFormat::Checksum(cluster_id, authority.data, payload);
}

static std::string Payload(uint64_t cluster_id, const ReplicaWork& w) {
  const auto& s = w.target.replica;
  RowWriter writer;
  writer(RecordFormat::kVersion, w.target.chunk.index, s.role, s.ordinal, s.endpoint.ip, s.endpoint.port,
         s.endpoint.rdma_port, w.action);
  writer(TaskChecksum(cluster_id, w, w.Operation(), writer.data));
  return std::move(writer.data);
}

TaskRecord PhysicalTasks::Read(const std::vector<std::optional<std::string>>& row) const {
  if (row.size() != kTaskColumns || !row[kNodeId] || !row[kDiskId] || !row[kOwner] || !row[kPayload])
    RecordFormat::Invalid();
  TaskRecord t;
  auto& w = t.work;
  auto& s = w.target.replica;
  w.ticket.task_id = Number(row[kTaskId]);
  w.blob = {cluster_id_, Number(row[kBlobId])};
  w.target.chunk.chunk_id = Number(row[kGroupId]);
  if (Number(row[kBucket]) != GroupClaimPolicy::Bucket(w.target.chunk.chunk_id)) RecordFormat::Invalid();
  const auto action = Number(row[kAction]);
  w.ticket.decision_revision = Number(row[kDecision]);
  w.target.chunk.placement_revision = Number(row[kPlacement]);
  s.unit_chunk_id = Number(row[kUnitId]);
  s.slot = Number(row[kSlot]);
  s.target = {*row[kNodeId], *row[kDiskId]};
  s.unique_id = Number(row[kUid]);
  const auto held = Number(row[kReconcile]);
  if (held > 1 || (held && row[kAvailableAt])) RecordFormat::Invalid();
  if (row[kAvailableAt])
    t.expires = Number(row[kAvailableAt]);
  else
    t.state = held ? TaskState::AwaitingReconciliation : TaskState::Completed;
  w.ticket.claim_generation = Number(row[kGeneration]);
  t.claim_owner = *row[kOwner];
  t.failures = Number(row[kFailures]);
  t.last_error = static_cast<kytestore_status_t>(Number(row[kLastError]));
  t.target_failed_since_us = Number(row[kFailedSince]);
  const std::string_view bytes = *row[kPayload];
  read_bytes_ += bytes.size();
  if (bytes.size() < 6 || bytes.size() > RecordFormat::kMaxBytes) RecordFormat::Invalid();
  const auto payload = bytes.substr(0, bytes.size() - sizeof(uint32_t));
  RowReader trailer(bytes.substr(payload.size()));
  uint32_t checksum;
  trailer(checksum);
  if (action >= ReplicaWork::Count ||
      checksum != TaskChecksum(cluster_id_, w, static_cast<ReplicaWork::Kind>(action), payload))
    RecordFormat::Invalid();
  RowReader reader(payload);
  uint8_t version;
  reader(version);
  if (version != RecordFormat::kVersion) RecordFormat::Invalid();
  reader(w.target.chunk.index, s.role, s.ordinal, s.endpoint.ip, s.endpoint.port, s.endpoint.rdma_port, w.action);
  if (!reader.bytes.empty() || action != w.Operation() || !t.ValidState()) RecordFormat::Invalid();
  return t;
}

const StoreRow* PhysicalTasks::Find(const StoreKey& key) const {
  if (key.table == Table::Work) {
    auto it = cache_.find(key);
    if (it != cache_.end()) return it->second ? &*it->second : nullptr;
  }
  auto result = Range(key, key, 1, false);
  auto& value = cache_[key];
  if (result.empty()) {
    value.reset();
    return nullptr;
  }
  value = std::move(result.front().second);
  return &*value;
}

StorePage PhysicalTasks::Range(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse, bool keys_only,
                               std::optional<unsigned> bucket) const {
  StorePage out;
  if (!limit || last < first) return out;
  if (first.table != last.table) RecordFormat::Invalid();
  using Access = MetadataStore::Access;
  // Claims select and lock the due row with its payload in the same scan. Group GC likewise consumes the
  // ticket immediately after discovering its owner entry. Both avoid a second primary-key lookup.
  const bool body = !keys_only && (first.table == Table::Work || access_ == Access::ClaimWork ||
                                   (first.table == Table::GcMember && access_ == Access::GcWrite));
  std::string fields, order, predicate;
  std::vector<SqlParam> params{cluster_id_};
  if (first.table == Table::Work) {
    fields = "task_id";
    order = fields;
    predicate = first.index || !first.name.empty() ? "task_id>? AND task_id<=?" : "task_id>=? AND task_id<=?";
    params.insert(params.end(), {first.owner, last.owner});
  } else if (first.table == Table::Ready) {
    fields = "available_at_us,task_id";
    order = reverse ? "available_at_us DESC,task_id" : fields;
    if (bucket) {
      predicate = "claim_bucket=? AND ";
      params.emplace_back(uint64_t(*bucket));
    }
    predicate += "available_at_us IS NOT NULL AND (available_at_us,task_id)";
    predicate += first.name.empty() ? ">=(?,?)" : ">(?,?)";
    predicate += " AND (available_at_us,task_id)<=(?,?)";
    params.insert(params.end(), {first.owner, first.index, last.owner, last.index});
  } else if (first.table == Table::GcMember) {
    fields = "blob_id,group_id,task_id";
    order = reverse ? "blob_id DESC,group_id DESC,task_id" : fields;
    predicate = "(blob_id,group_id,task_id)>=(?,?,?) AND (blob_id,group_id,task_id)<=(?,?,?)";
    params.insert(params.end(), {first.owner, first.index, MemberId(first), last.owner, last.index, MemberId(last)});
  } else {
    RecordFormat::Invalid();
  }
  // GC visits a bounded page and can yield after one large record. Leave large payloads out of the
  // prefetch so unvisited candidates cannot consume the body budget before the visitor reaches them.
  static const std::string gc_columns =
      TaskColumns().substr(0, TaskColumns().size() - kColumns[kPayload + 1].name.size()) +
      "CASE WHEN octet_length(payload)<=" + std::to_string(MetadataGc::kBodyBudget / MetadataGc::kTaskPage) +
      " THEN payload END";
  const bool bounded_gc = body && first.table == Table::GcMember && access_ == Access::GcWrite;
  const auto& selected = bounded_gc ? gc_columns : (body ? TaskColumns() : fields);
  auto query =
      "SELECT " + selected + " FROM ms_task_chunk_lifecycle WHERE cluster_id=? AND " + predicate + " ORDER BY " + order;
  query += reverse ? " DESC LIMIT ?" : " LIMIT ?";
  if (!keys_only) query += Lock(access_ == Access::ClaimWork);
  params.emplace_back(uint64_t(limit));
  SqlRows rows;
  Require(db_.QueryBound(query, params, rows));
  out.reserve(rows.size());
  for (const auto& row : rows) {
    uint64_t id, due = 0, blob = 0, group = 0;
    if (bounded_gc && row.size() == kTaskColumns && !row[kPayload]) {
      id = Number(row[kTaskId]);
      blob = Number(row[kBlobId]);
      group = Number(row[kGroupId]);
    } else if (body) {
      auto t = Read(row);
      id = t.work.ticket.task_id;
      due = t.expires;
      blob = t.work.blob.low;
      group = t.work.target.chunk.chunk_id;
      if (first.table == Table::Work) {
        out.emplace_back(StoreKey{Table::Work, id}, std::move(t));
        continue;
      }
      cache_.try_emplace(StoreKey{Table::Work, id}, std::move(t));
    } else {
      if (row.empty()) RecordFormat::Invalid();
      id = Number(row.back());
      if (first.table == Table::Ready) due = Number(row.front());
      if (first.table == Table::GcMember) {
        blob = Number(row.at(0));
        group = Number(row.at(1));
      }
    }
    StoreKey key{first.table, id};
    if (first.table == Table::Ready) key = {Table::Ready, due, id};
    if (first.table == Table::GcMember) key = MetadataGc::MemberKey(blob, group, id);
    out.emplace_back(std::move(key), id);
  }
  return out;
}

static void AppendId(std::string& ids, uint64_t id) {
  if (ids.size() > 1) ids += ',';
  kytestore::text::AppendDecimal(ids, id);
}

std::vector<StoreKey> PhysicalTasks::Prefetch(std::span<const StoreKey> keys, bool skip_busy) const {
  // Ready discovery already locks every selected physical row during claims. Receipt prefetch acquires
  // exact primary-key locks in ticket order before business validation.
  std::string ids = "{";
  for (const auto& key : keys) {
    if (key.table != Table::Work || key.index || !key.name.empty()) RecordFormat::Invalid();
    if (!cache_.contains(key)) AppendId(ids, key.owner);
  }
  if (ids.size() == 1) return {};
  ids += '}';
  SqlRows rows;
  Require(db_.Query("SELECT " + TaskColumns() +
                        " FROM ms_task_chunk_lifecycle WHERE cluster_id=? AND task_id=ANY(?::numeric[]) "
                        "ORDER BY task_id" +
                        std::string(Lock(skip_busy)),
                    {cluster_id_, ids}, rows));
  for (const auto& row : rows) {
    auto t = Read(row);
    const StoreKey key{Table::Work, t.work.ticket.task_id};
    cache_.insert_or_assign(key, std::move(t));
  }
  std::vector<StoreKey> busy;
  if (skip_busy) {
    for (const auto& key : keys)
      if (!cache_.contains(key)) busy.push_back(key);
    std::sort(busy.begin(), busy.end());
  }
  return busy;
}

uint64_t PhysicalTasks::Write(std::span<const std::pair<StoreKey, StoreRow>> rows, WriteMode mode) {
  // A bounded column batch has the same SQL and bind count at every fanout. PostgreSQL plans UNNEST
  // once per invocation and receives the binary identifiers and action payloads without escaping.
  static const std::string insert = [] {
    std::string statement =
        "INSERT INTO ms_task_chunk_lifecycle(cluster_id," + TaskColumns() + ") SELECT ?::numeric,inputs.* FROM unnest(";
    for (const auto& c : std::span(kColumns).subspan(1)) {
      statement += c.type == "bigint unsigned"     ? "?::numeric[],"
                   : c.type == "int unsigned"      ? "?::bigint[],"
                   : c.type == "smallint unsigned" ? "?::integer[],"
                   : c.type == "tinyint unsigned"  ? "?::smallint[],"
                                                   : "?::bytea[],";
    }
    statement.pop_back();
    return statement + ") AS inputs";
  }();
  static const std::string if_absent = insert + " ON CONFLICT(cluster_id,task_id) DO NOTHING";
  static const std::string upsert = [] {
    std::string statement = insert + " ON CONFLICT(cluster_id,task_id) DO UPDATE SET ";
    for (const auto& c : std::span(kColumns).subspan(2))
      statement.append(c.name).append("=excluded.").append(c.name).append(",");
    statement.pop_back();
    return statement;
  }();
  std::array<std::string, kTaskColumns> numbers;
  std::array<std::vector<std::string_view>, kTaskColumns> binaries;
  std::vector<std::string> payloads;
  payloads.reserve(rows.size());
  for (auto& a : numbers) {
    a.reserve(rows.size() * 10 + 2);
    a += '{';
  }
  const auto number = [&](size_t column, uint64_t v) {
    kytestore::text::AppendDecimal(numbers[column], v);
    numbers[column] += ',';
  };
  for (const auto& [key, row] : rows) {
    if (key.table != Table::Work || !std::holds_alternative<TaskRecord>(row)) RecordFormat::Invalid();
    const auto& t = std::get<TaskRecord>(row);
    const auto& w = t.work;
    const auto& s = w.target.replica;
    if (!key.owner || key.owner != w.ticket.task_id || key.index || !key.name.empty() || w.blob.high != cluster_id_ ||
        !w.blob.low || !w.target.chunk.chunk_id || !t.ValidState())
      RecordFormat::Invalid();
    number(kTaskId, key.owner);
    number(kBlobId, w.blob.low);
    number(kGroupId, w.target.chunk.chunk_id);
    number(kBucket, GroupClaimPolicy::Bucket(w.target.chunk.chunk_id));
    number(kReconcile, t.state == TaskState::AwaitingReconciliation);
    number(kAction, w.Operation());
    number(kDecision, w.ticket.decision_revision);
    number(kPlacement, w.target.chunk.placement_revision);
    number(kUnitId, s.unit_chunk_id);
    number(kSlot, s.slot);
    binaries[kNodeId].push_back(s.target.node_id);
    binaries[kDiskId].push_back(s.target.disk_id);
    number(kUid, s.unique_id);
    if (!t.Scheduled())
      numbers[kAvailableAt] += "NULL,";
    else
      number(kAvailableAt, t.expires);
    number(kGeneration, w.ticket.claim_generation);
    binaries[kOwner].push_back(t.claim_owner);
    number(kFailures, t.failures);
    number(kLastError, t.last_error);
    number(kFailedSince, t.target_failed_since_us);
    binaries[kPayload].push_back(payloads.emplace_back(Payload(cluster_id_, w)));
  }
  std::array<SqlParam, kTaskColumns + 1> params;
  params[0] = cluster_id_;
  for (size_t i = 0; i < kTaskColumns; ++i) {
    if (binaries[i].empty()) {
      numbers[i].back() = '}';
      params[i + 1] = std::string_view(numbers[i]);
    } else {
      params[i + 1] = SqlByteArray{binaries[i]};
    }
  }
  const auto& query = mode == WriteMode::Insert ? insert : mode == WriteMode::IfAbsent ? if_absent : upsert;
  uint64_t affected = 0;
  auto result = db_.WriteBound(query, params, &affected);
  if (result.code == metastore::Code::kAlreadyExists && mode == WriteMode::Insert)
    throw StoreFailure{{KYTESTORE_CORRUPTION, "physical ticket identity already exists"}};
  Require(std::move(result));
  return affected;
}

void PhysicalTasks::Complete(std::span<const std::pair<StoreKey, StoreRow>> rows) {
  std::string ids = "{";
  for (const auto& [key, row] : rows) {
    if (key.table != Table::Work || !std::get<TaskRecord>(row).Completed() || !cache_.contains(key))
      RecordFormat::Invalid();
    AppendId(ids, key.owner);
  }
  ids += '}';
  uint64_t affected = 0;
  // The receipt transaction holds each exact ticket FOR UPDATE and has just validated its generation,
  // binding and Group proof. Finalization needs no payload rewrite or separate Ready deletion.
  Require(
      db_.Write("UPDATE ms_task_chunk_lifecycle SET available_at_us=NULL,last_error=0 WHERE cluster_id=? "
                "AND task_id=ANY(?::numeric[]) AND available_at_us IS NOT NULL",
                {cluster_id_, ids}, &affected));
  if (affected != rows.size()) throw StoreFailure{{KYTESTORE_CONFLICT, "physical work grant changed"}};
}

static bool SameGrantInputs(const TaskRecord& old, const TaskRecord& t) {
  const auto& a = old.work;
  const auto& b = t.work;
  if (!b.OrdinarySeal() || !old.Scheduled() || !t.Scheduled() || a.blob.high != b.blob.high ||
      a.blob.low != b.blob.low || a.target.chunk != b.target.chunk ||
      a.ticket.decision_revision != b.ticket.decision_revision || a.ticket.task_id != b.ticket.task_id ||
      !b.ticket.claim_generation || b.ticket.claim_generation - 1 != a.ticket.claim_generation ||
      old.last_error != t.last_error || old.target_failed_since_us != t.target_failed_since_us ||
      old.failures != t.failures)
    return false;
  const auto* before = std::get_if<SealWork>(&a.action);
  const auto& after = std::get<SealWork>(b.action);
  return before && a.target.replica == b.target.replica && before->seal_length == after.seal_length &&
         before->seal_time == after.seal_time && before->admit == after.admit && before->freeze == after.freeze &&
         before->creation_tag == after.creation_tag && before->proof == after.proof && before->redo == after.redo &&
         before->layout.data_units == after.layout.data_units &&
         before->layout.parity_units == after.layout.parity_units &&
         before->layout.stripe_size_bytes == after.layout.stripe_size_bytes;
}

bool PhysicalTasks::Grant(std::span<const std::pair<StoreKey, StoreRow>> rows) {
  const auto& first = std::get<TaskRecord>(rows.front().second);
  std::string ids = "{";
  for (const auto& [key, row] : rows) {
    const auto& t = std::get<TaskRecord>(row);
    auto it = cache_.find(key);
    if (it == cache_.end() || !it->second || t.claim_owner != first.claim_owner || t.expires != first.expires ||
        t.work.ticket.claim_generation != first.work.ticket.claim_generation ||
        !SameGrantInputs(std::get<TaskRecord>(*it->second), t))
      return false;
    AppendId(ids, key.owner);
  }
  ids += '}';
  uint64_t affected = 0;
  const auto gen = first.work.ticket.claim_generation;
  Require(
      db_.Write("UPDATE ms_task_chunk_lifecycle SET available_at_us=?,claim_owner=?,claim_generation=? "
                "WHERE cluster_id=? AND task_id=ANY(?::numeric[]) AND available_at_us IS NOT NULL "
                "AND claim_generation=?",
                {first.expires, SqlBytes{first.claim_owner}, gen, cluster_id_, ids, gen - 1}, &affected));
  if (affected != rows.size()) throw StoreFailure{{KYTESTORE_CONFLICT, "physical claim generation changed"}};
  return true;
}

void PhysicalTasks::WriteRows(StorePage rows, bool replace) {
  if (rows.empty()) return;
  if (access_ == MetadataStore::Access::UnitReceipts) {
    Complete(rows);
  } else if (access_ != MetadataStore::Access::ClaimWork || !Grant(rows)) {
    // Large reclamations share one catalog transaction. Bound each parameter array independently.
    constexpr size_t kPage = 256;
    for (size_t at = 0; at < rows.size(); at += kPage) {
      const auto page = std::span(rows).subspan(at, std::min(kPage, rows.size() - at));
      if (Write(page, replace ? WriteMode::Replace : WriteMode::Insert) != page.size()) RecordFormat::Invalid();
    }
  }
  for (auto& [key, row] : rows) cache_.insert_or_assign(std::move(key), std::move(row));
}

bool PhysicalTasks::InsertIfAbsent(const StoreKey& key, const StoreRow& row) {
  const StorePage rows{{key, row}};
  if (!Write(rows, WriteMode::IfAbsent)) return false;
  cache_.insert_or_assign(key, row);
  return true;
}

bool PhysicalTasks::Remove(const StoreKey& key) {
  if (key.table != Table::Work || key.index || !key.name.empty()) RecordFormat::Invalid();
  uint64_t affected = 0;
  Require(db_.Write("DELETE FROM ms_task_chunk_lifecycle WHERE cluster_id=? AND task_id=?", {cluster_id_, key.owner},
                    &affected));
  cache_.insert_or_assign(key, std::nullopt);
  return affected != 0;
}
}  // namespace kyte::meta::sql
