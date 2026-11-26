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
  MysqlTransaction(MysqlSession& db, uint64_t ns, bool writable) : db_(db), ns_(ns), writable_(writable) {}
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
  static void Authority(MysqlSession& db, bool require_schema) {
    if (!require_schema) {
      Require(db.CheckAuthority());
      return;
    }
    static const std::string sql = "SELECT " + std::string(MysqlSession::kAuthoritySql) +
                                   ",(SELECT version FROM kyte_schema_versions WHERE component='metaserver')";
    MysqlRows rows;
    Require(db.Query(sql, {}, rows));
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
  const StoreRow* Find(const StoreKey& key) const override {
    auto cached = cache_.find(key);
    if (cached != cache_.end()) return cached->second ? &*cached->second : nullptr;
    const auto encoded = RowCodec::Key(key);
    MysqlRows rows;
    Require(db_.Query(writable_ ? "SELECT body FROM ms_records WHERE namespace_id=? AND record_key=? FOR UPDATE"
                                : "SELECT body FROM ms_records WHERE namespace_id=? AND record_key=? FOR SHARE",
                      {ns_, MysqlBytes{encoded}}, rows));
    auto& value = cache_[key];
    if (rows.empty()) return nullptr;
    if (rows.size() != 1 || !rows[0][0]) throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid MS record body"}};
    value = Decode(key, encoded, *rows[0][0]);
    return &*value;
  }
  StorePage Range(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse) const override {
    if (!limit || last < first) return {};
    constexpr std::string_view base =
        "SELECT record_key,body FROM ms_records WHERE namespace_id=? "
        "AND record_key>=? AND record_key<=? ORDER BY record_key ";
    std::string sql(base);
    sql += reverse ? "DESC" : "ASC";
    sql += writable_ ? " LIMIT ? FOR UPDATE" : " LIMIT ? FOR SHARE";
    auto low = RowCodec::Key(first), high = RowCodec::Key(last);
    MysqlRows rows;
    Require(db_.Query(sql, {ns_, MysqlBytes{low}, MysqlBytes{high}, uint64_t(limit)}, rows));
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
  std::vector<GroupRecord> ReadGroups(std::span<const uint64_t> ids) const override {
    if (ids.empty()) return {};
    std::string sql = "SELECT record_key,body FROM ms_records WHERE namespace_id=? AND record_key IN (";
    std::vector<metastore::MysqlParam> params{ns_};
    std::map<std::string, size_t, std::less<>> positions;
    for (auto id : ids) {
      auto [it, inserted] = positions.emplace(RowCodec::Key({Table::Group, id}), positions.size());
      if (!inserted) throw StoreFailure{{KYTESTORE_CORRUPTION, "duplicate group mapping"}};
      params.emplace_back(MysqlBytes{it->first});
      sql += "?,";
    }
    sql.back() = ')';
    sql += writable_ ? " FOR UPDATE" : " FOR SHARE";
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
    Require(
        db_.Write("INSERT INTO ms_records(namespace_id,record_key,body) VALUES(?,?,?) AS new "
                  "ON DUPLICATE KEY UPDATE body=new.body",
                  {ns_, MysqlBytes{encoded}, MysqlBytes{value}}));
    cache_.insert_or_assign(std::move(key), std::move(row));
  }
  void Erase(const StoreKey& key) override {
    BeforeWrite(key);
    auto encoded = RowCodec::Key(key);
    Require(db_.Write("DELETE FROM ms_records WHERE namespace_id=? AND record_key=?", {ns_, MysqlBytes{encoded}}));
    cache_.insert_or_assign(key, std::nullopt);
  }
  void DiscardWrites() override {
    if (!savepoint_) return;
    Require(db_.RollbackToSavepoint());
    // Preserve pointers to unrelated rows. Only rows modified since the savepoint changed visibility.
    for (const auto& key : changed_) cache_.erase(key);
    changed_.clear();
  }

 private:
  StoreRow Decode(const StoreKey& key, std::string_view encoded, std::string_view body) const {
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
    if (!savepoint_) {
      Require(db_.Savepoint());
      savepoint_ = true;
    }
    changed_.insert(key);
  }
  MysqlSession& db_;
  const uint64_t ns_;
  const bool writable_;
  bool savepoint_ = false;
  mutable std::optional<uint64_t> clock_;
  mutable std::map<StoreKey, std::optional<StoreRow>> cache_;
  std::set<StoreKey> changed_;
};

MysqlMetadataStore::MysqlMetadataStore(metastore::MetaStoreOptions options, uint64_t ns)
    : endpoint_(options.host + ":" + std::to_string(options.port) + "/" + options.database),
      pool_(std::move(options), metastore::MysqlPool::Isolation::Serializable),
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
  static constexpr MysqlColumn columns[] = {
      {"namespace_id", "bigint unsigned"}, {"record_key", "varbinary(272)"}, {"body", "mediumblob"}};
  static constexpr MysqlIndex indexes[] = {{"PRIMARY", "namespace_id,record_key", true}};
  static constexpr MysqlTable records{
      "ms_records",
      "CREATE TABLE IF NOT EXISTS ms_records(namespace_id BIGINT UNSIGNED NOT NULL,record_key VARBINARY(272) "
      "NOT NULL,"
      "body MEDIUMBLOB NOT NULL,PRIMARY KEY(namespace_id,record_key)) ENGINE=InnoDB",
      columns, indexes};
  // Widen only the SQL key. Existing version-8 row bodies and their checksums stay valid.
  static_assert(RecordFormat::kVersion == 8, "Register a schema step when changing the stored row format");
  static_assert(KYTESTORE_BLOB_NAME_MAX_BYTES + 17 == 1041);
  static constexpr MysqlColumn wide_columns[] = {columns[0], {"record_key", "varbinary(1041)"}, columns[2]};
  static constexpr MysqlTable wide_records{records.name, {}, wide_columns, indexes};
  if (!namespace_id_) return {KYTESTORE_INVALID_ARGUMENT, "missing MS namespace"};
  std::unique_ptr<MysqlSession> db;
  try {
    MysqlTransaction::Require(pool_.Acquire(db));
    MysqlTransaction::Authority(*db, false);
    MysqlSchemaBackend backend(*db);
    const auto require_empty = [&]() -> metastore::Result {
      MysqlRows found;
      auto result = db->Query("SELECT 1 FROM ms_records LIMIT 1", {}, found);
      if (result.ok() && !found.empty())
        return {metastore::Code::kConflict, "use a fresh metadata database for the new MS record format"};
      return result;
    };
    const auto verify = [&] { return backend.VerifyTable(records); };
    const auto verify_wide = [&] { return backend.VerifyTable(wide_records); };
    const auto widen = [&]() -> metastore::Result {
      auto result = verify_wide();
      if (result.code != metastore::Code::kConflict) return result;
      result = verify();
      if (!result.ok()) return result;
      return db->Admin("ALTER TABLE ms_records MODIFY COLUMN record_key VARBINARY(1041) NOT NULL");
    };
    const SchemaStep steps[] = {{[&] { return backend.EnsureTable(records); }, verify},
                                {require_empty, verify},
                                {require_empty, verify},
                                {require_empty, verify},
                                {require_empty, verify},
                                {require_empty, verify},
                                {require_empty, verify},
                                {require_empty, verify},
                                {widen, verify_wide}};
    static_assert(std::size(steps) == kSchemaVersion);
    const SchemaPlan plan{"metaserver", steps};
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
    MysqlTransaction::Require(pool_.Acquire(db));
    stage = "begin";
    MysqlTransaction::Require(db->Begin());
    stage = "authority";
    MysqlTransaction::Authority(*db, true);
    if (expired()) return timeout;
    MysqlTransaction tx(*db, namespace_id_, writable);
    stage = "records";
    auto result = action(tx);
    // Check the primary again after lock waits, before publishing either data or a business rejection.
    stage = "authority";
    MysqlTransaction::Authority(*db, true);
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
