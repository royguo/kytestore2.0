#include <algorithm>
#include <map>
#include <set>

#include "kyte/meta/record_format.h"
#include "kyte/meta/sql_store.h"
#include "kytestore/log.h"
#include "kytestore/system_util.h"
#include "postgres_create.h"
#include "row_codec.h"

namespace kyte::meta {
using metastore::SqlBytes;
using metastore::SqlRows;
using metastore::SqlSession;
using sql::RowCodec;

class SqlTransaction final : public Transaction {
 public:
  SqlTransaction(SqlSession& db, uint64_t ns, MetadataStore::Access access, std::optional<uint64_t> clock = {})
      : db_(db),
        ns_(ns),
        access_(access),
        writable_(MetadataStore::Writable(access)),
        yield_locks_(MetadataStore::Collection(access) || access == MetadataStore::Access::CatalogMaintenance),
        clock_(clock) {}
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
  static void Authority(SqlSession& db, bool pin_schema) {
    static const metastore::SqlStatement sql([](const metastore::SqlDialect& d) {
      return "SELECT " + d.Authority() + ",(SELECT version FROM kyte_schema_versions WHERE component='metaserver')";
    });
    static const metastore::SqlStatement pinned([](const metastore::SqlDialect& d) {
      return "SELECT " + d.Authority() +
             ",(SELECT version FROM kyte_schema_versions WHERE component='metaserver' FOR SHARE)";
    });
    SqlRows rows;
    Require(db.Query((pin_schema ? pinned : sql).For(db), {}, rows));
    VerifyAuthority(db, rows, 2);
  }
  // Both physical transactions perform bounded, ordered primary-key work. On a fresh, rapidly growing
  // Ready index, a bitmap plan can visit the entire backlog and sort before applying LIMIT. Scope this
  // preference to the transaction; SDK queries, the GC and other pool users keep their own plans.
  static uint64_t PinPhysicalPage(SqlSession& db) {
    static const metastore::SqlStatement start([](const metastore::SqlDialect& d) {
      return "SELECT " + d.Authority() +
             ",(SELECT version FROM kyte_schema_versions WHERE component='metaserver' FOR SHARE)," + d.Clock() +
             ",set_config('enable_bitmapscan','off',true)";
    });
    SqlRows rows;
    Require(db.Query(start.For(db), {}, rows));
    VerifyAuthority(db, rows, 4);
    uint64_t now = 0;
    if (!rows[0][2] || !kytestore::SystemUtil::ParseUnsigned(*rows[0][2], now) || !now)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid SQL lease clock"}};
    return now;
  }
  static void VerifyAuthority(SqlSession& db, const SqlRows& rows, size_t columns) {
    Require(db.CheckAuthority(rows));
    static const auto pg_version = std::to_string(SqlMetadataStore::kPostgresSchemaVersion);
    static const auto mysql_version = std::to_string(SqlMetadataStore::kCatalogSchemaVersion);
    const auto& version = db.Postgres() ? pg_version : mysql_version;
    if (rows.size() != 1 || rows[0].size() != columns || rows[0][1] != version)
      throw StoreFailure{{KYTESTORE_UNAVAILABLE, "MS schema version " + version + " is required"}};
  }
  uint64_t NowMicros() const override {
    // Sample lazily, after reads that may have waited for a conflicting writer.
    if (!clock_) {
      SqlRows rows;
      static const metastore::SqlStatement clock([](const metastore::SqlDialect& d) { return "SELECT " + d.Clock(); });
      Require(db_.Query(clock.For(db_), {}, rows));
      uint64_t now = 0;
      if (rows.size() != 1 || !rows[0][0] || !kytestore::SystemUtil::ParseUnsigned(*rows[0][0], now) || !now)
        throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid SQL lease clock"}};
      clock_ = now;
    }
    return *clock_;
  }
  size_t ReadBytes() const override { return read_bytes_; }
  const StoreRow* Find(const StoreKey& key) const override {
    auto cached = cache_.find(key);
    if (cached != cache_.end()) return cached->second ? &*cached->second : nullptr;
    const auto encoded = RowCodec::Key(key);
    SqlRows rows;
    constexpr std::string_view read = "SELECT body FROM ms_records WHERE namespace_id=? AND record_key=?";
    constexpr std::string_view shared = "SELECT body FROM ms_records WHERE namespace_id=? AND record_key=? FOR SHARE";
    constexpr std::string_view update = "SELECT body FROM ms_records WHERE namespace_id=? AND record_key=? FOR UPDATE";
    constexpr std::string_view try_update =
        "SELECT body FROM ms_records WHERE namespace_id=? AND record_key=? FOR UPDATE NOWAIT";
    auto sql = shared;
    if (NonlockingRead()) sql = read;
    if (writable_ && !(access_ == MetadataStore::Access::ClaimWork && key.table == Table::Group))
      sql = yield_locks_ ? try_update : update;
    Require(db_.QueryBytes(sql, {ns_, SqlBytes{encoded}}, rows));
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
    SqlRows rows;
    Require(db_.QueryBytes(RangeSql(reverse), {ns_, SqlBytes{low}, SqlBytes{high}, uint64_t(limit)}, rows));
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
    SqlRows rows;
    constexpr std::string_view asc =
        "SELECT record_key FROM ms_records WHERE namespace_id=? AND record_key BETWEEN ? AND ? ORDER BY record_key "
        "LIMIT ?";
    constexpr std::string_view desc =
        "SELECT record_key FROM ms_records WHERE namespace_id=? AND record_key BETWEEN ? AND ? ORDER BY record_key "
        "DESC LIMIT ?";
    Require(db_.QueryBytes(reverse ? desc : asc, {ns_, SqlBytes{low}, SqlBytes{high}, uint64_t(limit)}, rows));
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
    std::vector<metastore::SqlParam> params;
    params.reserve(ids.size() + 1);
    params.emplace_back(ns_);
    std::map<std::string, size_t, std::less<>> positions;
    for (auto id : ids) {
      auto [it, inserted] = positions.emplace(RowCodec::Key({Table::Group, id}), positions.size());
      if (!inserted) throw StoreFailure{{KYTESTORE_CORRUPTION, "duplicate group mapping"}};
      params.emplace_back(SqlBytes{it->first});
      sql += "?,";
    }
    sql.back() = ')';
    if (!NonlockingRead()) sql += writable_ ? " FOR UPDATE" : " FOR SHARE";
    SqlRows rows;
    Require(db_.QueryBytesBound(sql, params, rows));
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
    const auto sql = db_.Postgres()
                         ? "INSERT INTO ms_records(namespace_id,record_key,body) VALUES(?,?,?) "
                           "ON CONFLICT(namespace_id,record_key) DO UPDATE SET body=excluded.body"
                         : "INSERT INTO ms_records(namespace_id,record_key,body) VALUES(?,?,?) AS new ON DUPLICATE KEY "
                           "UPDATE body=new.body";
    Require(db_.Write(sql, {ns_, SqlBytes{encoded}, SqlBytes{value}}));
    cache_.insert_or_assign(std::move(key), std::move(row));
  }
  bool InsertIfAbsent(const StoreKey& key, const StoreRow& row) override {
    BeforeWrite(key);
    const auto encoded = RowCodec::Key(key);
    const auto value = RowCodec::Encode(ns_, encoded, row);
    uint64_t affected = 0;
    // The pool opens connections without CLIENT_FOUND_ROWS. A duplicate is an unchanged row (zero affected).
    // Avoid SELECT FOR UPDATE on an absent key, which locks the gap shared with unrelated inserts.
    Require(db_.Write(db_.Postgres() ? "INSERT INTO ms_records(namespace_id,record_key,body) VALUES(?,?,?) "
                                       "ON CONFLICT(namespace_id,record_key) DO NOTHING"
                                     : "INSERT INTO ms_records(namespace_id,record_key,body) VALUES(?,?,?) "
                                       "ON DUPLICATE KEY UPDATE record_key=ms_records.record_key",
                      {ns_, SqlBytes{encoded}, SqlBytes{value}}, &affected));
    if (affected) cache_.insert_or_assign(key, row);
    return affected != 0;
  }
  void InsertNew(StorePage rows) override { WriteRows(std::move(rows), false); }
  void SaveGroups(std::vector<GroupRecord> groups) override {
    StorePage rows;
    rows.reserve(groups.size());
    for (auto& g : groups) rows.emplace_back(StoreKey{Table::Group, g.chunk.plan.key.chunk_id}, std::move(g));
    WriteRows(std::move(rows), true);
  }
  void PutWorkRows(StorePage rows) override {
    for (const auto& [key, row] : rows)
      if (key.table != Table::Work && key.table != Table::Ready &&
          !(access_ == MetadataStore::Access::SealReceipts && key.table == Table::Group))
        RecordFormat::Invalid();
    WriteRows(std::move(rows), true);
  }
  std::vector<StoreKey> PrefetchWorkRows(Table table, std::span<const StoreKey> keys, bool skip_busy) const override {
    if (table != Table::Work && table != Table::Group) RecordFormat::Invalid();
    if (keys.empty()) return {};
    std::vector<std::string> encoded;
    std::vector<metastore::SqlParam> params;
    auto predicate = KeyList(table, keys, encoded, params);
    const auto lock = table == Table::Group && skip_busy ? " FOR SHARE" : " FOR UPDATE";
    SqlRows rows;
    Require(db_.QueryBytesBound("SELECT record_key,body FROM ms_records WHERE " + predicate + " ORDER BY record_key" +
                                    lock + (skip_busy ? " SKIP LOCKED" : ""),
                                params, rows));
    for (const auto& row : rows) {
      if (row.size() != 2 || !row[0] || !row[1]) RecordFormat::Invalid();
      const auto key = RowCodec::ReadKey(*row[0]);
      cache_.insert_or_assign(key, Decode(key, *row[0], *row[1]));
    }
    if (!skip_busy || rows.size() == keys.size()) return {};
    std::vector<StoreKey> busy;
    for (const auto& key : keys)
      if (!cache_.contains(key)) busy.push_back(key);
    if (busy.empty()) RecordFormat::Invalid();
    std::sort(busy.begin(), busy.end());
    // The Ready lock pins the dependency. A plain READ COMMITTED probe sees a locked row without waiting;
    // a committed dangling reference must surface as corruption instead of circulating forever.
    encoded.clear();
    params.clear();
    predicate = KeyList(table, busy, encoded, params);
    Require(db_.QueryBytesBound("SELECT record_key FROM ms_records WHERE " + predicate, params, rows));
    if (rows.size() != busy.size()) throw StoreFailure{{KYTESTORE_CORRUPTION, "missing work claim dependency"}};
    return busy;
  }
  void EraseReady(std::span<const StoreKey> keys) override {
    if (keys.empty()) return;
    std::vector<std::string> encoded;
    std::vector<metastore::SqlParam> params;
    auto predicate = KeyList(Table::Ready, keys, encoded, params);
    for (const auto& key : keys) BeforeWrite(key);
    uint64_t affected = 0;
    Require(db_.WriteBound("DELETE FROM ms_records WHERE " + predicate, params, &affected));
    // Each selected index belongs to a locked ticket. A mismatch must roll back the claim.
    if (affected != keys.size()) throw StoreFailure{{KYTESTORE_CONFLICT, "ready index changed during batch"}};
    for (const auto& key : keys) {
      cache_.insert_or_assign(key, std::nullopt);
      RecordErase(key, {});
    }
  }
  Status ReserveIds(IdKind kind, uint64_t count, IdRange& range) override {
    range = {};
    if (!writable_ || kind >= IdKind::Count || !count) return {KYTESTORE_INVALID_ARGUMENT, "invalid ID reservation"};
    const auto key = uint64_t(kind);
    Require(db_.Write(db_.Postgres()
                          ? "INSERT INTO ms_id_allocator(namespace_id,id_kind,reserved_through) VALUES(?,?,0) "
                            "ON CONFLICT(namespace_id,id_kind) DO NOTHING"
                          : "INSERT INTO ms_id_allocator(namespace_id,id_kind,reserved_through) VALUES(?,?,0) "
                            "ON DUPLICATE KEY UPDATE reserved_through=ms_id_allocator.reserved_through",
                      {ns_, key}));
    SqlRows rows;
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
    Require(
        db_.Write("DELETE FROM ms_records WHERE namespace_id=? AND record_key=?", {ns_, SqlBytes{encoded}}, &affected));
    cache_.insert_or_assign(key, std::nullopt);
    return affected != 0;
  }
  void RollbackWrites() override {
    if (access_ == MetadataStore::Access::ClaimWork || access_ == MetadataStore::Access::SealReceipts)
      throw StoreFailure{{KYTESTORE_INTERNAL, "physical work requires full transaction rollback"}};
    if (!savepoint_) return;
    Require(db_.RollbackToSavepoint());
    // Preserve pointers to unrelated rows. Only rows modified since the savepoint changed visibility.
    for (const auto& key : changed_) cache_.erase(key);
    changed_.clear();
  }

 private:
  std::string KeyList(Table table, std::span<const StoreKey> keys, std::vector<std::string>& encoded,
                      std::vector<metastore::SqlParam>& params) const {
    std::string predicate = "namespace_id=? AND record_key IN (";
    encoded.reserve(keys.size());
    params.reserve(keys.size() + 1);
    params.emplace_back(ns_);
    for (const auto& key : keys) {
      if (key.table != table) RecordFormat::Invalid();
      params.emplace_back(SqlBytes{encoded.emplace_back(RowCodec::Key(key))});
      predicate += "?,";
    }
    predicate.back() = ')';
    return predicate;
  }
  void WriteRows(StorePage rows, bool replace) {
    if (rows.empty()) return;
    std::string sql = "INSERT INTO ms_records(namespace_id,record_key,body) VALUES";
    std::vector<std::pair<std::string, std::string>> bytes;
    std::vector<metastore::SqlParam> params;
    bytes.reserve(rows.size());  // Bound string views must remain stable until the statement returns.
    params.reserve(rows.size() * 3);
    for (const auto& [key, row] : rows) {
      BeforeWrite(key);
      auto& [encoded, body] = bytes.emplace_back();
      encoded = RowCodec::Key(key);
      body = RowCodec::Encode(ns_, encoded, row);
      params.insert(params.end(), {ns_, SqlBytes{encoded}, SqlBytes{body}});
      sql += "(?,?,?),";
    }
    sql.pop_back();
    if (replace)
      sql += db_.Postgres() ? " ON CONFLICT(namespace_id,record_key) DO UPDATE SET body=excluded.body"
                            : " AS new ON DUPLICATE KEY UPDATE body=new.body";
    auto result = db_.WriteBound(sql, params);
    if (result.code == metastore::Code::kAlreadyExists)
      throw StoreFailure{{KYTESTORE_CORRUPTION, "new catalog key already exists"}};
    Require(std::move(result));
    for (auto& [key, row] : rows) cache_.insert_or_assign(std::move(key), std::move(row));
  }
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
    return yield_locks_ ? sql.nowait : sql.update;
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
    if (access_ == MetadataStore::Access::ClaimWork && key.table != Table::Ready && key.table != Table::Work)
      throw StoreFailure{{KYTESTORE_INTERNAL, "work claim may only update tickets and their ready indexes"}};
    // Claims and healthy receipts commit their entire page or roll back. They never retain an operation
    // rejection inside a partially undone transaction.
    if (access_ == MetadataStore::Access::ClaimWork || access_ == MetadataStore::Access::SealReceipts) return;
    if (!savepoint_) {
      Require(db_.Savepoint());
      savepoint_ = true;
    }
    changed_.insert(key);
  }
  SqlSession& db_;
  const uint64_t ns_;
  const MetadataStore::Access access_;
  const bool writable_;
  const bool yield_locks_;
  bool savepoint_ = false;
  mutable size_t read_bytes_ = 0;
  mutable std::optional<uint64_t> clock_;
  mutable std::map<StoreKey, std::optional<StoreRow>> cache_;
  std::set<StoreKey> changed_;
};

SqlMetadataStore::SqlMetadataStore(metastore::MetaStoreOptions options, uint64_t ns)
    : endpoint_(options.backend + "://" + options.host + ":" + std::to_string(options.Port()) + "/" + options.database),
      postgres_(options.backend == "postgres"),
      pool_(options, metastore::SqlPool::Isolation::Serializable),
      physical_pool_(
          [&] {
            auto physical = options;
            physical.pool_size = 1;  // The coordinator owns one catalog transaction at a time.
            return physical;
          }(),
          metastore::SqlPool::Isolation::Serializable),
      background_pool_(
          [&] {
            options.pool_size = 1;
            options.pool_wait = std::chrono::milliseconds(20);
            options.io_timeout_seconds = 2;
            return options;
          }(),
          metastore::SqlPool::Isolation::Maintenance),
      namespace_id_(ns) {}

void SqlMetadataStore::LogFailure(const Call& call, bool writable, const char* stage, const StoreFailure& f) {
  if (!kytestore::logging::Enabled(kytestore::logging::Level::WARNING)) return;
  // Keep corruption and ambiguous decisions visible during a sustained connectivity incident.
  const auto code = f.status.code;
  auto& limit = warnings_[code == KYTESTORE_CORRUPTION ? 0 : code == KYTESTORE_OUTCOME_UNKNOWN ? 1 : 2];
  if (!limit.Allow(kytestore::logging::MonotonicNs(), 30000000000ULL)) return;
  const char* reason = "backend";
  if (code == KYTESTORE_CORRUPTION || f.status.message.starts_with("MS schema") ||
      (f.status.message.starts_with("incompatible MySQL table") ||
       f.status.message.starts_with("incompatible PostgreSQL table")) ||
      f.status.message.starts_with("schema metaserver"))
    reason = f.status.message.c_str();
  else if (f.status.cause_code == KYTESTORE_NOT_FOUND)
    reason = "sql_table_missing";
  LOG(WARNING,
      "MS metastore endpoint=%s namespace=%llu trace_id=%llu stage=%s writable=%u code=%s cause=%s "
      "table=%d owner=%llu index=%llu reason=%s",
      endpoint_.c_str(), static_cast<unsigned long long>(namespace_id_), static_cast<unsigned long long>(call.trace_id),
      stage, unsigned(writable), kytestore_status_label(code), kytestore_status_label(f.status.cause_code), f.table,
      static_cast<unsigned long long>(f.owner), static_cast<unsigned long long>(f.index), reason);
}

Status SqlMetadataStore::Schema(bool apply) {
  using namespace metastore;
  static_assert(RecordFormat::kVersion == 15, "Bump the MS schema version when changing stored rows");
  static_assert(KYTESTORE_BLOB_NAME_MAX_BYTES + 17 == 1041);
  static constexpr SqlColumn columns[] = {
      {"namespace_id", "bigint unsigned"}, {"record_key", "varbinary(1041)"}, {"body", "mediumblob"}};
  static constexpr SqlIndex indexes[] = {{"PRIMARY", "namespace_id,record_key", true}};
  static constexpr SqlTable records{
      "ms_records",
      "CREATE TABLE IF NOT EXISTS ms_records(namespace_id BIGINT UNSIGNED NOT NULL,record_key VARBINARY(1041) "
      "NOT NULL,body MEDIUMBLOB NOT NULL,PRIMARY KEY(namespace_id,record_key)) ENGINE=InnoDB",
      columns, indexes};
  static constexpr SqlColumn allocator_columns[] = {
      columns[0], {"id_kind", "tinyint unsigned"}, {"reserved_through", "bigint unsigned"}};
  static constexpr SqlIndex allocator_indexes[] = {{"PRIMARY", "namespace_id,id_kind", true}};
  static constexpr SqlTable allocator{
      "ms_id_allocator",
      "CREATE TABLE IF NOT EXISTS ms_id_allocator(namespace_id BIGINT UNSIGNED NOT NULL,id_kind TINYINT UNSIGNED "
      "NOT NULL,reserved_through BIGINT UNSIGNED NOT NULL,PRIMARY KEY(namespace_id,id_kind)) ENGINE=InnoDB",
      allocator_columns, allocator_indexes};
  if (!namespace_id_) return {KYTESTORE_INVALID_ARGUMENT, "missing MS namespace"};
  std::unique_ptr<SqlSession> db;
  try {
    SqlTransaction::Require(pool_.Acquire(db));
    SqlTransaction::Require(db->CheckAuthority());
    SqlSchemaBackend backend(*db);
    const auto initialize = [&]() -> metastore::Result {
      auto s = backend.EnsureTable(records);
      if (s.ok()) s = backend.EnsureTable(allocator);
      if (!s.ok()) return s;
      // Empty tables may remain after interrupted initial DDL. A populated, unversioned
      // catalog cannot establish which format or which outstanding ID grants it belongs to.
      SqlRows rows;
      s = db->Query("SELECT 1 WHERE EXISTS(SELECT 1 FROM ms_records) OR EXISTS(SELECT 1 FROM ms_id_allocator)", {},
                    rows);
      if (s.ok() && !rows.empty()) return {metastore::Code::kConflict, "unversioned MS catalog contains data"};
      return s.ok() && postgres_ ? sql::PostgresCreate::Install(*db) : s;
    };
    const auto verify = [&] {
      auto s = backend.VerifyTable(records);
      if (s.ok()) s = backend.VerifyTable(allocator);
      return s.ok() && postgres_ ? sql::PostgresCreate::Verify(*db) : s;
    };
    const SchemaStep steps[] = {{initialize, verify}};
    const SchemaPlan plan{"metaserver", steps, postgres_ ? kPostgresSchemaVersion : kCatalogSchemaVersion};
    SqlTransaction::Require(apply ? SchemaManager::Apply(backend, plan) : SchemaManager::Check(backend, plan));
    return {};
  } catch (const StoreFailure& failure) {
    LogFailure({}, apply, "schema", failure);
    return failure.status;
  }
}
Status SqlMetadataStore::ApplySchema() { return Schema(true); }
Status SqlMetadataStore::CheckSchema() { return Schema(false); }

std::optional<Status> SqlMetadataStore::TryCreateBlob(const Call& call, const BlobCreateRows& rows) {
  if (!postgres_) return std::nullopt;
  if (!namespace_id_ || call.namespace_id != namespace_id_)
    return Status{KYTESTORE_NAMESPACE_MISMATCH, "wrong MS store namespace"};
  const v2::local::IoDeadline deadline(call.timeout_us);
  if (!deadline.Remaining()) return Status{KYTESTORE_DEADLINE_EXCEEDED, "CreateBlob expired before checkout"};
  try {
    std::unique_ptr<SqlSession> db;
    SqlTransaction::Require(pool_.Acquire(db));
    bool inserted = false;
    SqlTransaction::Require(sql::PostgresCreate::Insert(*db, namespace_id_, rows, deadline, inserted));
    // The PL/pgSQL exception block rolls back all four rows before reporting a primary-key collision.
    // Releasing this lease before falling back also permits a one-connection pool to make progress.
    if (!inserted) return std::nullopt;
    return Status{};
  } catch (const StoreFailure& failure) {
    LogFailure(call, true, "create_blob", failure);
    return failure.status;
  } catch (const std::bad_alloc&) {
    return Status{KYTESTORE_OUT_OF_MEMORY, "CreateBlob encoding allocation failed"};
  }
}

Status SqlMetadataStore::ReadOne(const Call& call, const StoreKey& key, std::optional<StoreRow>& out) {
  if (!postgres_) return MetadataStore::ReadOne(call, key, out);
  out.reset();
  if (!namespace_id_ || call.namespace_id != namespace_id_)
    return {KYTESTORE_NAMESPACE_MISMATCH, "wrong MS store namespace"};
  const v2::local::IoDeadline deadline(call.timeout_us);
  static const Status timeout{KYTESTORE_DEADLINE_EXCEEDED, "metadata point read expired"};
  if (deadline.Expired()) return timeout;
  try {
    std::unique_ptr<SqlSession> db;
    SqlTransaction::Require(pool_.Acquire(db));
    const auto encoded = RowCodec::Key(key);
    // One statement snapshot covers both the schema and the value. The scalar subquery preserves the guard
    // row on a miss. The lease still uses its ordinary session reset on return.
    static const auto query = "SELECT " + metastore::SqlDialect(true).Authority() +
                              ",(SELECT version FROM public.kyte_schema_versions WHERE component='metaserver'),"
                              "(SELECT body FROM public.ms_records WHERE namespace_id=? AND record_key=?)";
    SqlRows rows;
    if (deadline.Expired()) return timeout;
    SqlTransaction::Require(db->Query(query, {namespace_id_, SqlBytes{encoded}}, rows));
    SqlTransaction::VerifyAuthority(*db, rows, 3);
    if (deadline.Expired()) return timeout;
    if (rows[0][2]) out = RowCodec::Decode(namespace_id_, encoded, *rows[0][2]);
    return {};
  } catch (StoreFailure& failure) {
    failure.table = static_cast<int>(key.table);
    failure.owner = key.owner;
    failure.index = key.index;
    LogFailure(call, false, "point_read", failure);
    return failure.status;
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, "metadata point read allocation failed"};
  }
}

Status SqlMetadataStore::Run(const Call& call, bool writable, const std::function<Status(Transaction&)>& action) {
  return Execute(call, writable ? Access::Write : Access::Read, action);
}
Status SqlMetadataStore::Background(const Call& call, bool writable,
                                    const std::function<Status(Transaction&)>& action) {
  return Execute(call, writable ? Access::GcWrite : Access::GcRead, action);
}
Status SqlMetadataStore::RunSealReceipts(const Call& call, const std::function<Status(Transaction&)>& action) {
  // A CS confirms existing keys. After a competing disk updates the same Group, read its committed mask under
  // FOR UPDATE and add our slots. No range or absence check participates in this decision.
  return Execute(call, Access::SealReceipts, action, SqlSession::Isolation::ReadCommittedWrite);
}
metastore::SqlPool& SqlMetadataStore::PoolFor(Access access) {
  switch (access) {
    case Access::ClaimWork:
    case Access::SealReceipts:
    case Access::WorkResult:
      return physical_pool_;
    case Access::CatalogMaintenance:
    case Access::GcRead:
    case Access::GcWrite:
      return background_pool_;
    default:
      return pool_;
  }
}
Status SqlMetadataStore::RunCatalogMaintenance(const Call& call, const std::function<Status(Transaction&)>& action) {
  return Execute(call, Access::CatalogMaintenance, action, SqlSession::Isolation::Serializable);
}
Status SqlMetadataStore::RunWorkResult(const Call& call, const std::function<Status(Transaction&)>& action) {
  return Execute(call, Access::WorkResult, action);
}
Status SqlMetadataStore::RunWorkClaim(const Call& call, const std::function<Status(Transaction&)>& action) {
  return Execute(call, Access::ClaimWork, action);
}
Status SqlMetadataStore::ReadMapSnapshot(const Call& call, const std::function<Status(Transaction&)>& action) {
  return Execute(call, Access::ReadMap, action);
}
Status SqlMetadataStore::ReserveIds(const Call& call, IdKind kind, uint64_t count, IdRange& out) {
  out = {};
  if (!count || kind >= IdKind::Count) return {KYTESTORE_INVALID_ARGUMENT, "invalid ID reservation"};
  IdRange tentative;
  // This decision has only one input row, locked through publication. READ COMMITTED observes the winner after
  // waiting on a concurrent refill and avoids aborting another MS's grant on an obsolete snapshot.
  auto s = Execute(
      call, Access::Write, [&](SqlTransaction& tx) { return tx.ReserveIds(kind, count, tentative); },
      SqlSession::Isolation::ReadCommittedWrite);
  if (s.ok()) out = tentative;
  return s;
}
template <class Action>
Status SqlMetadataStore::Execute(const Call& call, Access access, const Action& action,
                                 SqlSession::Isolation isolation) {
  const bool writable = Writable(access), background = Collection(access);
  if (background && pool_.Saturated()) return {KYTESTORE_BUSY, "MS foreground SQL pool is saturated"};
  if (!namespace_id_ || call.namespace_id != namespace_id_)
    return {KYTESTORE_NAMESPACE_MISMATCH, "wrong MS store namespace"};
  const auto started = std::chrono::steady_clock::now();
  const auto expired = [&] {
    return uint64_t(std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - started)
                        .count()) >= call.timeout_us;
  };
  const auto timeout = Status{KYTESTORE_DEADLINE_EXCEEDED, "MS deadline expired before commit"};
  if (expired()) return timeout;
  MetadataRemovalLog removals;
  const char* stage = "acquire";
  try {
    std::unique_ptr<SqlSession> db;
    auto& pool = PoolFor(access);
    SqlTransaction::Require(pool.Acquire(db));
    stage = "begin";
    if (access == Access::GcWrite) isolation = SqlSession::Isolation::Serializable;
    if (access == Access::ClaimWork) isolation = SqlSession::Isolation::ReadCommittedWrite;
    if (access == Access::ReadMap) isolation = SqlSession::Isolation::RepeatableRead;
    SqlTransaction::Require(db->Begin(isolation));
    stage = "authority";
    // PostgreSQL serializable SELECTs use a snapshot. Hold the version row across a decision so a schema
    // publication cannot race its commit. InnoDB already locks plain reads at SERIALIZABLE.
    const bool pin_schema = db->Postgres() || access == Access::ClaimWork || access == Access::ReadMap;
    std::optional<uint64_t> now;
    if (db->Postgres() && (access == Access::ClaimWork || access == Access::SealReceipts))
      now = SqlTransaction::PinPhysicalPage(*db);
    else
      SqlTransaction::Authority(*db, pin_schema);
    if (expired()) return timeout;
    SqlTransaction tx(*db, namespace_id_, access, now);
    stage = "records";
    auto result = action(tx);
    // Check the primary again after lock waits, before publishing either data or a business rejection.
    stage = "authority";
    SqlTransaction::Authority(*db, pin_schema);
    if (expired()) return timeout;
    if (!result.ok()) {
      stage = "rollback";
      SqlTransaction::Require(db->Rollback());
      if (result.code == KYTESTORE_CORRUPTION) {
        stage = "records";
        throw StoreFailure{std::move(result)};
      }
      return result;
    }
    stage = "commit";
    // The business callback has already executed. Losing the COMMIT reply can leave a durable decision;
    // the operation ID is the authority for replay after reconnect.
    auto committed = SqlTransaction::Storage(db->Commit());
    if (!committed.ok()) {
      if (!writable && committed.code == KYTESTORE_OUTCOME_UNKNOWN) committed.code = KYTESTORE_UNAVAILABLE;
      throw StoreFailure{std::move(committed)};
    }
    removals = tx.TakeRemovalLog();
  } catch (const StoreFailure& failure) {
    LogFailure(call, writable, stage, failure);
    return failure.status;
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, "MS metastore transaction allocation failed"};
  }
  // The database lease and row locks are released before writing to the process log.
  removals.Write(call, background);
  return {};
}
}  // namespace kyte::meta
