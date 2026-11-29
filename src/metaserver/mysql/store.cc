#include <algorithm>
#include <map>
#include <set>

#include "kyte/meta/mysql_store.h"
#include "kyte/meta/record_format.h"
#include "kytestore/log.h"
#include "kytestore/system_util.h"
#include "row_codec.h"

namespace kyte::meta {
using metastore::MysqlBytes;
using metastore::MysqlRows;
using metastore::MysqlSession;
using mysql::RowCodec;

class MysqlTransaction final : public Transaction {
 public:
  MysqlTransaction(MysqlSession& db, uint64_t ns, MetadataStore::Access access)
      : db_(db),
        ns_(ns),
        access_(access),
        writable_(MetadataStore::Writable(access)),
        background_(MetadataStore::Collection(access)) {}
  static Status Storage(metastore::Result r) {
    // Missing SQL objects describe an unavailable schema. Only a successful SELECT can prove absence.
    if (r.code == metastore::Code::kNotFound) {
      r.cause = r.code;
      r.code = metastore::Code::kUnavailable;
    }
    return {static_cast<kytestore_status_t>(r.code), std::move(r.message), static_cast<kytestore_status_t>(r.cause)};
  }
  static void Require(metastore::Result result) {
    if (!result.ok()) throw StoreFailure{Storage(std::move(result))};
  }
  static void Authority(MysqlSession& db, bool pin_schema) {
    static const std::string prefix = "SELECT " + std::string(MysqlSession::kAuthoritySql) +
                                      ",(SELECT version FROM kyte_schema_versions WHERE component='metaserver'";
    static const std::string sql = prefix + ')';
    // Snapshot readers and queue claims explicitly pin the schema while accessing records.
    static const std::string pinned = prefix + " FOR SHARE)";
    MysqlRows rows;
    Require(db.Query(pin_schema ? pinned : sql, {}, rows));
    Require(db.CheckAuthority(rows));
    static const auto version = std::to_string(MysqlMetadataStore::kSchemaVersion);
    if (rows.size() != 1 || rows[0].size() != 2 || rows[0][1] != version)
      throw StoreFailure{{KYTESTORE_UNAVAILABLE, "MS schema version " + version + " is required"}};
  }
  uint64_t NowMicros() const override {
    // Sample lazily, after reads that may have waited for a conflicting writer.
    if (!clock_) {
      MysqlRows rows;
      Require(db_.Query("SELECT CAST(UNIX_TIMESTAMP(NOW(6))*1000000 AS UNSIGNED)", {}, rows));
      uint64_t now = 0;
      if (rows.size() != 1 || !rows[0][0] || !kytestore::SystemUtil::ParseUnsigned(*rows[0][0], now) || !now)
        throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid MySQL lease clock"}};
      clock_ = now;
    }
    return *clock_;
  }
  size_t ReadBytes() const override { return read_bytes_; }
  const StoreRow* Find(const StoreKey& key) const override {
    auto cached = cache_.find(key);
    if (cached != cache_.end()) return cached->second ? &*cached->second : nullptr;
    const auto encoded = RowCodec::Key(key);
    MysqlRows rows;
    constexpr std::string_view read = "SELECT body FROM ms_records WHERE namespace_id=? AND record_key=?";
    constexpr std::string_view shared = "SELECT body FROM ms_records WHERE namespace_id=? AND record_key=? FOR SHARE";
    constexpr std::string_view update = "SELECT body FROM ms_records WHERE namespace_id=? AND record_key=? FOR UPDATE";
    constexpr std::string_view try_update =
        "SELECT body FROM ms_records WHERE namespace_id=? AND record_key=? FOR UPDATE NOWAIT";
    auto sql = shared;
    if (NonlockingRead()) sql = read;
    if (writable_ && !(access_ == MetadataStore::Access::ClaimWork && key.table == Table::Group))
      sql = background_ ? try_update : update;
    Require(db_.Query(sql, {ns_, MysqlBytes{encoded}}, rows));
    auto& value = cache_[key];
    if (rows.empty()) return nullptr;
    if (rows.size() != 1 || !rows[0][0]) throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid MS record body"}};
    value = Decode(key, encoded, *rows[0][0]);
    return &*value;
  }
  StorePage Range(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse) const override {
    if (!limit || last < first) return {};
    if (access_ == MetadataStore::Access::ClaimWork && (first.table != Table::Ready || last.table != Table::Ready))
      throw StoreFailure{{KYTESTORE_INTERNAL, "work claim range must select ready tickets"}};
    auto low = RowCodec::Key(first), high = RowCodec::Key(last);
    MysqlRows rows;
    Require(db_.Query(RangeSql(reverse), {ns_, MysqlBytes{low}, MysqlBytes{high}, uint64_t(limit)}, rows));
    StorePage page;
    page.reserve(rows.size());
    for (const auto& row : rows) {
      if (!row[0] || !row[1]) throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid MS range record"}};
      auto key = RowCodec::ReadKey(*row[0]);
      auto value = Decode(key, *row[0], *row[1]);
      page.emplace_back(std::move(key), std::move(value));
    }
    return page;
  }
  std::vector<StoreKey> Keys(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse) const override {
    if (!limit || last < first) return {};
    const auto low = RowCodec::Key(first), high = RowCodec::Key(last);
    MysqlRows rows;
    constexpr std::string_view asc =
        "SELECT record_key FROM ms_records WHERE namespace_id=? AND record_key BETWEEN ? AND ? ORDER BY record_key "
        "LIMIT ?";
    constexpr std::string_view desc =
        "SELECT record_key FROM ms_records WHERE namespace_id=? AND record_key BETWEEN ? AND ? ORDER BY record_key "
        "DESC LIMIT ?";
    Require(db_.Query(reverse ? desc : asc, {ns_, MysqlBytes{low}, MysqlBytes{high}, uint64_t(limit)}, rows));
    std::vector<StoreKey> keys;
    keys.reserve(rows.size());
    for (const auto& row : rows) {
      if (row.size() != 1 || !row[0]) RecordFormat::Invalid();
      keys.push_back(RowCodec::ReadKey(*row[0]));
    }
    return keys;
  }
  std::vector<GroupRecord> ReadGroups(std::span<const uint64_t> ids) const override {
    if (ids.empty()) return {};
    std::string sql = "SELECT record_key,body FROM ms_records WHERE namespace_id=? AND record_key IN (";
    std::vector<metastore::MysqlParam> params;
    params.reserve(ids.size() + 1);
    params.emplace_back(ns_);
    std::map<std::string, size_t, std::less<>> positions;
    for (auto id : ids) {
      auto [it, inserted] = positions.emplace(RowCodec::Key({Table::Group, id}), positions.size());
      if (!inserted) throw StoreFailure{{KYTESTORE_CORRUPTION, "duplicate group mapping"}};
      params.emplace_back(MysqlBytes{it->first});
      sql += "?,";
    }
    sql.back() = ')';
    if (!NonlockingRead()) sql += writable_ ? " FOR UPDATE" : " FOR SHARE";
    MysqlRows rows;
    Require(db_.QueryBound(sql, params, rows));
    if (rows.size() != ids.size()) throw StoreFailure{{KYTESTORE_CORRUPTION, "referenced group is missing"}};
    std::vector<GroupRecord> groups(ids.size());
    for (const auto& row : rows) {
      if (!row[0] || !row[1]) throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid group row"}};
      auto it = positions.find(*row[0]);
      if (it == positions.end()) throw StoreFailure{{KYTESTORE_CORRUPTION, "unexpected group key"}};
      auto decoded = Decode({Table::Group, ids[it->second]}, *row[0], *row[1]);
      groups[it->second] = std::get<GroupRecord>(std::move(decoded));
    }
    return groups;
  }
  void Put(StoreKey key, StoreRow row) override {
    BeforeWrite(key);
    auto encoded = RowCodec::Key(key);
    auto value = RowCodec::Encode(ns_, encoded, row);
    const auto sql = key.table == Table::GcAuditBatch
                         ? "INSERT INTO ms_records(namespace_id,record_key,body) VALUES(?,?,?)"
                         : "INSERT INTO ms_records(namespace_id,record_key,body) VALUES(?,?,?) AS new ON DUPLICATE KEY "
                           "UPDATE body=new.body";
    Require(db_.Write(sql, {ns_, MysqlBytes{encoded}, MysqlBytes{value}}));
    cache_.insert_or_assign(std::move(key), std::move(row));
  }
  bool InsertIfAbsent(const StoreKey& key, const StoreRow& row) override {
    BeforeWrite(key);
    const auto encoded = RowCodec::Key(key);
    const auto value = RowCodec::Encode(ns_, encoded, row);
    uint64_t affected = 0;
    // The pool opens connections without CLIENT_FOUND_ROWS. A duplicate is an unchanged row (zero affected).
    // Avoid SELECT FOR UPDATE on an absent key, which locks the gap shared with unrelated inserts.
    Require(
        db_.Write("INSERT INTO ms_records(namespace_id,record_key,body) VALUES(?,?,?) "
                  "ON DUPLICATE KEY UPDATE record_key=ms_records.record_key",
                  {ns_, MysqlBytes{encoded}, MysqlBytes{value}}, &affected));
    if (affected) cache_.insert_or_assign(key, row);
    return affected != 0;
  }
  void InsertNew(StorePage rows) override {
    if (rows.empty()) return;
    std::string sql = "INSERT INTO ms_records(namespace_id,record_key,body) VALUES";
    std::vector<std::pair<std::string, std::string>> bytes;
    std::vector<metastore::MysqlParam> params;
    bytes.reserve(rows.size());  // Bound string views must remain stable until the statement returns.
    params.reserve(rows.size() * 3);
    for (const auto& [key, row] : rows) {
      BeforeWrite(key);
      auto& [encoded, body] = bytes.emplace_back();
      encoded = RowCodec::Key(key);
      body = RowCodec::Encode(ns_, encoded, row);
      params.insert(params.end(), {ns_, MysqlBytes{encoded}, MysqlBytes{body}});
      sql += "(?,?,?),";
    }
    sql.pop_back();
    auto result = db_.WriteBound(sql, params);
    if (result.code == metastore::Code::kAlreadyExists)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "new catalog key already exists"}};
    Require(std::move(result));
    for (auto& [key, row] : rows) cache_.insert_or_assign(std::move(key), std::move(row));
  }
  Status ReserveIds(IdKind kind, uint64_t count, IdRange& range) override {
    range = {};
    if (!writable_ || kind >= IdKind::Count || !count) return {KYTESTORE_INVALID_ARGUMENT, "invalid ID reservation"};
    const auto key = uint64_t(kind);
    Require(
        db_.Write("INSERT INTO ms_id_allocator(namespace_id,id_kind,reserved_through) VALUES(?,?,0) "
                  "ON DUPLICATE KEY UPDATE reserved_through=ms_id_allocator.reserved_through",
                  {ns_, key}));
    MysqlRows rows;
    Require(db_.Query("SELECT reserved_through FROM ms_id_allocator WHERE namespace_id=? AND id_kind=? FOR UPDATE",
                      {ns_, key}, rows));
    uint64_t high = 0;
    if (rows.size() != 1 || !rows.front()[0] || !kytestore::SystemUtil::ParseUnsigned(*rows[0][0], high))
      return {KYTESTORE_CORRUPTION, "invalid ID high-water mark"};
    const auto reserved = IdRange::After(high, count);
    if (!reserved.remaining) return {KYTESTORE_METADATA_LIMIT_EXCEEDED, "ID sequence exhausted"};
    Require(db_.Write("UPDATE ms_id_allocator SET reserved_through=? WHERE namespace_id=? AND id_kind=?",
                      {reserved.last, ns_, key}));
    range = reserved;
    return {};
  }
  bool RemoveRow(const StoreKey& key) override {
    BeforeWrite(key);
    auto encoded = RowCodec::Key(key);
    uint64_t affected = 0;
    Require(db_.Write("DELETE FROM ms_records WHERE namespace_id=? AND record_key=?", {ns_, MysqlBytes{encoded}},
                      &affected));
    cache_.insert_or_assign(key, std::nullopt);
    return affected != 0;
  }
  void RollbackWrites() override {
    if (!savepoint_) return;
    Require(db_.RollbackToSavepoint());
    // Preserve pointers to unrelated rows. Only rows modified since the savepoint changed visibility.
    for (const auto& key : changed_) cache_.erase(key);
    changed_.clear();
  }

 private:
  std::string_view RangeSql(bool reverse) const {
    struct Statements {
      std::string snapshot;  // Consistent read of the map or the GC index.
      std::string shared;    // Foreground read that pins the selected rows.
      std::string update;    // Foreground mutation that waits for ownership.
      std::string nowait;    // GC mutation that yields to a competing owner.
      std::string claim;     // Work claim that skips tickets already held by another worker.
    };
    const auto build = [](std::string_view direction) {
      std::string base =
          "SELECT record_key,body FROM ms_records WHERE namespace_id=? "
          "AND record_key>=? AND record_key<=? ORDER BY record_key ";
      base.append(direction).append(" LIMIT ?");
      return Statements{base, base + " FOR SHARE", base + " FOR UPDATE", base + " FOR UPDATE NOWAIT",
                        base + " FOR UPDATE SKIP LOCKED"};
    };
    static const auto ascending = build("ASC"), descending = build("DESC");
    const auto& sql = reverse ? descending : ascending;
    if (access_ == MetadataStore::Access::ClaimWork) return sql.claim;
    if (NonlockingRead()) return sql.snapshot;
    if (!writable_) return sql.shared;
    return background_ ? sql.nowait : sql.update;
  }
  bool NonlockingRead() const {
    return access_ == MetadataStore::Access::ReadMap || access_ == MetadataStore::Access::GcRead;
  }
  StoreRow Decode(const StoreKey& key, std::string_view encoded, std::string_view body) const {
    read_bytes_ += body.size();
    try {
      return RowCodec::Decode(ns_, encoded, body);
    } catch (StoreFailure& error) {
      error.table = int(key.table);
      error.owner = key.owner;
      error.index = key.index;
      throw;
    }
  }
  void BeforeWrite(const StoreKey& key) {
    if (!writable_) throw StoreFailure{{KYTESTORE_CONFLICT, "write in a read-only MS transaction"}};
    if (access_ == MetadataStore::Access::ClaimWork && key.table != Table::Ready && key.table != Table::Work &&
        key.table != Table::GcAuditBatch)
      throw StoreFailure{{KYTESTORE_INTERNAL, "work claim may only update tickets and their audit records"}};
    if (!savepoint_) {
      Require(db_.Savepoint());
      savepoint_ = true;
    }
    changed_.insert(key);
  }
  MysqlSession& db_;
  const uint64_t ns_;
  const MetadataStore::Access access_;
  const bool writable_;
  const bool background_;
  bool savepoint_ = false;
  mutable size_t read_bytes_ = 0;
  mutable std::optional<uint64_t> clock_;
  mutable std::map<StoreKey, std::optional<StoreRow>> cache_;
  std::set<StoreKey> changed_;
};

MysqlMetadataStore::MysqlMetadataStore(metastore::MetaStoreOptions options, uint64_t ns)
    : endpoint_(options.host + ":" + std::to_string(options.port) + "/" + options.database),
      pool_(options, metastore::MysqlPool::Isolation::Serializable),
      background_pool_(
          [&] {
            options.pool_size = 1;
            options.pool_wait = std::chrono::milliseconds(20);
            options.io_timeout_seconds = 2;
            return options;
          }(),
          metastore::MysqlPool::Isolation::Maintenance),
      namespace_id_(ns) {}

void MysqlMetadataStore::LogFailure(const Call& call, bool writable, const char* stage, const StoreFailure& f) {
  if (!kytestore::logging::Enabled(kytestore::logging::Level::WARNING)) return;
  // Keep corruption and ambiguous decisions visible during a sustained connectivity incident.
  const auto code = f.status.code;
  auto& limit = warnings_[code == KYTESTORE_CORRUPTION ? 0 : code == KYTESTORE_OUTCOME_UNKNOWN ? 1 : 2];
  if (!limit.Allow(kytestore::logging::MonotonicNs(), 30000000000ULL)) return;
  const char* reason = "backend";
  if (code == KYTESTORE_CORRUPTION || f.status.message.starts_with("MS schema") ||
      f.status.message.starts_with("incompatible MySQL table") || f.status.message.starts_with("schema metaserver"))
    reason = f.status.message.c_str();
  else if (f.status.cause_code == KYTESTORE_NOT_FOUND)
    reason = "sql_table_missing";
  LOG(WARNING,
      "MS MySQL endpoint=%s namespace=%llu trace_id=%llu stage=%s writable=%u code=%s cause=%s "
      "table=%d owner=%llu index=%llu reason=%s",
      endpoint_.c_str(), static_cast<unsigned long long>(namespace_id_), static_cast<unsigned long long>(call.trace_id),
      stage, unsigned(writable), kytestore_status_label(code), kytestore_status_label(f.status.cause_code), f.table,
      static_cast<unsigned long long>(f.owner), static_cast<unsigned long long>(f.index), reason);
}

Status MysqlMetadataStore::Schema(bool apply) {
  using namespace metastore;
  static_assert(RecordFormat::kVersion == 9, "Bump the MS schema version when changing stored rows");
  static_assert(KYTESTORE_BLOB_NAME_MAX_BYTES + 17 == 1041);
  static constexpr MysqlColumn columns[] = {
      {"namespace_id", "bigint unsigned"}, {"record_key", "varbinary(1041)"}, {"body", "mediumblob"}};
  static constexpr MysqlIndex indexes[] = {{"PRIMARY", "namespace_id,record_key", true}};
  static constexpr MysqlTable records{
      "ms_records",
      "CREATE TABLE IF NOT EXISTS ms_records(namespace_id BIGINT UNSIGNED NOT NULL,record_key VARBINARY(1041) "
      "NOT NULL,body MEDIUMBLOB NOT NULL,PRIMARY KEY(namespace_id,record_key)) ENGINE=InnoDB",
      columns, indexes};
  static constexpr MysqlColumn allocator_columns[] = {
      columns[0], {"id_kind", "tinyint unsigned"}, {"reserved_through", "bigint unsigned"}};
  static constexpr MysqlIndex allocator_indexes[] = {{"PRIMARY", "namespace_id,id_kind", true}};
  static constexpr MysqlTable allocator{
      "ms_id_allocator",
      "CREATE TABLE IF NOT EXISTS ms_id_allocator(namespace_id BIGINT UNSIGNED NOT NULL,id_kind TINYINT UNSIGNED "
      "NOT NULL,reserved_through BIGINT UNSIGNED NOT NULL,PRIMARY KEY(namespace_id,id_kind)) ENGINE=InnoDB",
      allocator_columns, allocator_indexes};
  if (!namespace_id_) return {KYTESTORE_INVALID_ARGUMENT, "missing MS namespace"};
  std::unique_ptr<MysqlSession> db;
  try {
    MysqlTransaction::Require(pool_.Acquire(db));
    MysqlTransaction::Require(db->CheckAuthority());
    MysqlSchemaBackend backend(*db);
    const auto initialize = [&]() -> metastore::Result {
      auto s = backend.EnsureTable(records);
      if (s.ok()) s = backend.EnsureTable(allocator);
      if (!s.ok()) return s;
      // Empty tables may remain after interrupted initial DDL. A populated, unversioned
      // catalog cannot establish which format or which outstanding ID grants it belongs to.
      MysqlRows rows;
      s = db->Query("SELECT 1 WHERE EXISTS(SELECT 1 FROM ms_records) OR EXISTS(SELECT 1 FROM ms_id_allocator)", {},
                    rows);
      if (s.ok() && !rows.empty()) return {metastore::Code::kConflict, "unversioned MS catalog contains data"};
      return s;
    };
    const auto verify = [&] {
      auto s = backend.VerifyTable(records);
      return s.ok() ? backend.VerifyTable(allocator) : s;
    };
    const SchemaStep steps[] = {{initialize, verify}};
    const SchemaPlan plan{"metaserver", steps, kSchemaVersion};
    MysqlTransaction::Require(apply ? SchemaManager::Apply(backend, plan) : SchemaManager::Check(backend, plan));
    return {};
  } catch (const StoreFailure& failure) {
    LogFailure({}, apply, "schema", failure);
    return failure.status;
  }
}
Status MysqlMetadataStore::ApplySchema() { return Schema(true); }
Status MysqlMetadataStore::CheckSchema() { return Schema(false); }

Status MysqlMetadataStore::Run(const Call& call, bool writable, const std::function<Status(Transaction&)>& action) {
  return Execute(call, writable ? Access::Write : Access::Read, action);
}
Status MysqlMetadataStore::Background(const Call& call, bool writable,
                                      const std::function<Status(Transaction&)>& action) {
  return Execute(call, writable ? Access::GcWrite : Access::GcRead, action);
}
Status MysqlMetadataStore::RunWorkClaim(const Call& call, const std::function<Status(Transaction&)>& action) {
  return Execute(call, Access::ClaimWork, action);
}
Status MysqlMetadataStore::ReadMapSnapshot(const Call& call, const std::function<Status(Transaction&)>& action) {
  return Execute(call, Access::ReadMap, action);
}
Status MysqlMetadataStore::ReserveIds(const Call& call, IdKind kind, uint64_t count, IdRange& out) {
  out = {};
  if (!count || kind >= IdKind::Count) return {KYTESTORE_INVALID_ARGUMENT, "invalid ID reservation"};
  IdRange tentative;
  auto s = Execute(call, Access::Write, [&](MysqlTransaction& tx) { return tx.ReserveIds(kind, count, tentative); });
  if (s.ok()) out = tentative;
  return s;
}
template <class Action>
Status MysqlMetadataStore::Execute(const Call& call, Access access, const Action& action) {
  const bool writable = Writable(access), background = Collection(access);
  if (background && pool_.Saturated()) return {KYTESTORE_BUSY, "MS foreground MySQL pool is saturated"};
  if (!namespace_id_ || call.namespace_id != namespace_id_)
    return {KYTESTORE_NAMESPACE_MISMATCH, "wrong MS store namespace"};
  const auto started = std::chrono::steady_clock::now();
  const auto expired = [&] {
    return uint64_t(std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - started)
                        .count()) >= call.timeout_us;
  };
  const auto timeout = Status{KYTESTORE_DEADLINE_EXCEEDED, "MS deadline expired before commit"};
  if (expired()) return timeout;
  std::unique_ptr<MysqlSession> db;
  const char* stage = "acquire";
  try {
    MysqlTransaction::Require((background ? background_pool_ : pool_).Acquire(db));
    stage = "begin";
    auto isolation = MysqlSession::Isolation::SessionDefault;
    if (access == Access::GcWrite) isolation = MysqlSession::Isolation::Serializable;
    if (access == Access::ClaimWork) isolation = MysqlSession::Isolation::ReadCommittedWrite;
    if (access == Access::ReadMap) isolation = MysqlSession::Isolation::RepeatableRead;
    MysqlTransaction::Require(db->Begin(isolation));
    stage = "authority";
    const bool pin_schema = access == Access::ClaimWork || access == Access::ReadMap;
    MysqlTransaction::Authority(*db, pin_schema);
    if (expired()) return timeout;
    MysqlTransaction tx(*db, namespace_id_, access);
    stage = "records";
    auto result = action(tx);
    if (result.ok() && writable) tx.PersistAudit(call, background);
    // Check the primary again after lock waits, before publishing either data or a business rejection.
    stage = "authority";
    MysqlTransaction::Authority(*db, pin_schema);
    if (expired()) return timeout;
    if (!result.ok()) {
      stage = "rollback";
      MysqlTransaction::Require(db->Rollback());
      if (result.code == KYTESTORE_CORRUPTION) {
        stage = "records";
        throw StoreFailure{std::move(result)};
      }
      return result;
    }
    stage = "commit";
    // The business callback has already executed. Losing the COMMIT reply can leave a durable decision;
    // the operation ID is the authority for replay after reconnect.
    auto committed = MysqlTransaction::Storage(db->Commit());
    if (!committed.ok()) {
      if (!writable && committed.code == KYTESTORE_OUTCOME_UNKNOWN) committed.code = KYTESTORE_UNAVAILABLE;
      throw StoreFailure{std::move(committed)};
    }
    return {};
  } catch (const StoreFailure& failure) {
    LogFailure(call, writable, stage, failure);
    return failure.status;
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, "MS MySQL transaction allocation failed"};
  }
}
}  // namespace kyte::meta
