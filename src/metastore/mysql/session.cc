#include <errmsg.h>
#include <mysql.h>
#include <mysqld_error.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <condition_variable>

#include "kyte/metastore/mysql.h"
#include "kytestore/common/log.h"
#include "kytestore/common/system_util.h"
#ifdef KYTE_BUNDLED_MYSQL_AUTH
#include <dlfcn.h>

#include <filesystem>
#endif
#include <mutex>

namespace kyte::metastore {
class MysqlDriver {
 public:
  static std::string_view Verb(std::string_view sql) {
    sql.remove_prefix(std::min(sql.size(), sql.find_first_not_of(" \t\r\n")));
    return sql.substr(0, sql.find_first_of(" \t\r\n("));
  }
  static bool Is(std::string_view verb, std::string_view keyword) {
    return verb.size() == keyword.size() && std::equal(verb.begin(), verb.end(), keyword.begin(),
                                                       [](unsigned char a, char b) { return std::toupper(a) == b; });
  }
  static bool Ready() {
    static const int initialized = mysql_library_init(0, nullptr, nullptr);
    if (initialized) return false;
    thread_local Thread thread;
    return thread.ready;
  }
#ifdef KYTE_BUNDLED_MYSQL_AUTH
  static const std::string& PluginDirectory() {
    static const std::string directory = []() -> std::string {
      Dl_info info{};
      if (!dladdr(reinterpret_cast<const void*>(&mysql_get_client_info), &info) || !info.dli_fname) return {};
      auto lib = std::filesystem::path(info.dli_fname).parent_path();
      std::error_code error;
      return std::filesystem::is_regular_file(lib / "caching_sha2_password.so", error) ? lib.string() : std::string{};
    }();
    return directory;
  }
#endif
  static bool Disconnected(unsigned error) {
    return error == CR_SERVER_GONE_ERROR || error == CR_SERVER_LOST || error == CR_SERVER_LOST_EXTENDED ||
           error == CR_CONNECTION_ERROR || error == CR_CONN_HOST_ERROR;
  }
  static Result Error(unsigned error, std::string message, bool uncertain = false) {
    // MariaDB Connector/C headers may omit the MySQL 8 ER_LOCK_NOWAIT wire number.
    constexpr unsigned kLockNowait = 3572;
    Code code = Code::kIoError;
    if (Disconnected(error))
      code = Code::kUnavailable;
    else if (error == ER_LOCK_DEADLOCK || error == ER_LOCK_WAIT_TIMEOUT || error == kLockNowait)
      code = Code::kBusy;
    else if (error == ER_DUP_ENTRY)
      code = Code::kAlreadyExists;
    else if (error == ER_NO_SUCH_TABLE)
      code = Code::kNotFound;
    else if (error == ER_ACCESS_DENIED_ERROR || error == ER_BAD_DB_ERROR || error == ER_DATA_TOO_LONG ||
             error == ER_WARN_DATA_OUT_OF_RANGE || error == ER_TRUNCATED_WRONG_VALUE ||
             error == ER_TRUNCATED_WRONG_VALUE_FOR_FIELD)
      code = Code::kInvalidArgument;
    Result result{code, "MySQL " + std::to_string(error) + ": " + message};
    return uncertain && (Disconnected(error) || code == Code::kIoError)
               ? kytestore::client::UnknownMutation(std::move(result))
               : result;
  }

 private:
  struct Thread {
    bool ready = mysql_thread_init() == 0;  // The helper thread is ready for work.
    ~Thread() {
      if (ready) mysql_thread_end();
    }
  };
};

using MysqlHandle = std::unique_ptr<MYSQL, decltype(&mysql_close)>;
struct MysqlPoolState {
  MysqlPoolState(MetaStoreOptions config, MysqlPool::Isolation level) : options(std::move(config)), isolation(level) {}
  MetaStoreOptions options;              // MySQL connection and pool limits.
  const MysqlPool::Isolation isolation;  // Transaction isolation selected for new connections.
  std::mutex mutex;                      // Mutex protecting the pool.
  std::condition_variable available;     // Signals a returned connection or available slot.
  std::vector<MysqlHandle> idle;         // Reusable idle database connections.
  unsigned open = 0;                     // Number of opened or reserved connections.
  bool closed = false;                   // Pool is shutting down.
  enum Stage { Connect, Reset, PoolWait, Begin, Query, Write, Admin, Savepoint, Commit, Rollback, Authority, Count };
  struct FailureLog {
    kytestore::logging::RateLimit limit;           // Rate limiter for repeated failures.
    kytestore::logging::RateLimit recovery_limit;  // Rate limiter for recovery notices.
    std::atomic<uint64_t> occurrences{0};          // Failures observed for this stage.
    std::atomic<bool> failing{false};              // This stage is currently reporting a failure.
  };
  std::array<FailureLog, Count> failures;  // Per-stage failure reporting state.
  static constexpr const char* stage_names[]{"connect", "reset",     "acquire", "begin",    "query",    "write",
                                             "admin",   "savepoint", "commit",  "rollback", "authority"};
  void Recovered(Stage stage) {
    auto& log = failures[stage];
    if (log.failing.load(std::memory_order_relaxed) && log.failing.exchange(false, std::memory_order_relaxed) &&
        log.recovery_limit.Allow(kytestore::SystemUtil::MonotonicNanos(), 30000000000ULL)) {
      LOG(INFO, "mysql event=success_after_failure stage=%s host=%s port=%u database=%s suppressed=%llu",
          stage_names[stage], options.host.c_str(), unsigned(options.Port()), options.database.c_str(),
          static_cast<unsigned long long>(log.occurrences.exchange(0, std::memory_order_relaxed)));
    }
  }
  void Failed(Stage stage, Code code, unsigned native, unsigned long connection, const char* reason = "driver") {
    if (!kytestore::logging::Enabled(kytestore::logging::Level::WARNING)) return;
    auto& log = failures[stage];
    log.failing.store(true, std::memory_order_relaxed);
    log.occurrences.fetch_add(1, std::memory_order_relaxed);
    if (log.limit.Allow(kytestore::SystemUtil::MonotonicNanos(), 30000000000ULL)) {
      const auto count = log.occurrences.exchange(0, std::memory_order_relaxed);
      LOG(WARNING,
          "mysql stage=%s host=%s port=%u database=%s connection=%lu code=%s mysql_errno=%u occurrences=%llu "
          "reason=%s",
          stage_names[stage], options.host.c_str(), unsigned(options.Port()), options.database.c_str(), connection,
          kytestore::client::CodeName(code), native, static_cast<unsigned long long>(count), reason);
    }
  }
};

struct MysqlSession::Impl {
  explicit Impl(std::shared_ptr<MysqlPoolState> pool) : pool(std::move(pool)) {}
  std::shared_ptr<MysqlPoolState> pool;                   // Shared owning connection pool.
  MysqlHandle handle{nullptr, mysql_close};               // Leased native MySQL connection.
  bool transaction = false;                               // A database transaction is active.
  bool failed = false;                                    // Session observed an operation failure.
  bool discard = false;                                   // Connection must be discarded instead of reused.
  MysqlPoolState::Stage stage = MysqlPoolState::Connect;  // Database operation stage used to classify failure.
  Result Error(unsigned error, const char* message, bool uncertain = false) {
    if (MysqlDriver::Disconnected(error)) discard = true;
    if (transaction) failed = true;
    auto result = MysqlDriver::Error(error, message, uncertain);
    if (result.code == Code::kOutcomeUnknown) discard = true;
    if (result.code != Code::kAlreadyExists && result.code != Code::kNotFound)
      pool->Failed(stage, result.code, error, handle ? mysql_thread_id(handle.get()) : 0);
    return result;
  }
  Result Control(const char* sql, bool committing = false) {
    if (mysql_query(handle.get(), sql)) return Error(mysql_errno(handle.get()), mysql_error(handle.get()), committing);
    return {};
  }
  Result Connect() {
    const auto& config = pool->options;
    handle.reset(mysql_init(nullptr));
    if (!handle) return {Code::kOutOfMemory, "initializing MySQL connection"};
    my_bool reconnect = false, verify = true;
    auto* conn = handle.get();
#ifdef KYTE_BUNDLED_MYSQL_AUTH
    const auto& plugins = MysqlDriver::PluginDirectory();
    if (!plugins.empty() && mysql_options(conn, MYSQL_PLUGIN_DIR, plugins.c_str()))
      return Error(mysql_errno(conn), mysql_error(conn));
#endif
    if (mysql_options(conn, MYSQL_OPT_RECONNECT, &reconnect) ||
        mysql_options(conn, MYSQL_OPT_CONNECT_TIMEOUT, &config.io_timeout_seconds) ||
        mysql_options(conn, MYSQL_OPT_READ_TIMEOUT, &config.io_timeout_seconds) ||
        mysql_options(conn, MYSQL_OPT_WRITE_TIMEOUT, &config.io_timeout_seconds) ||
        (!config.tls_ca.empty() && (mysql_options(conn, MYSQL_OPT_SSL_CA, config.tls_ca.c_str()) ||
                                    mysql_options(conn, MYSQL_OPT_SSL_VERIFY_SERVER_CERT, &verify) ||
                                    mysql_options(conn, MYSQL_OPT_SSL_ENFORCE, &verify))))
      return Error(mysql_errno(conn), mysql_error(conn));
    unsigned protocol = MYSQL_PROTOCOL_TCP;
    if (mysql_options(conn, MYSQL_OPT_PROTOCOL, &protocol) ||
        !mysql_real_connect(conn, config.host.c_str(), config.user.c_str(), config.password.c_str(),
                            config.database.c_str(), config.Port(), nullptr, 0))
      return Error(mysql_errno(conn), mysql_error(conn));
    if (!config.tls_ca.empty() && !mysql_get_ssl_cipher(conn))
      return {Code::kUnavailable, "MySQL TLS verification required"};
    return Configure();
  }
  Result Configure() {
    // Preserve site SQL modes while making overflow and truncation fail before a metadata write can commit.
    static constexpr std::string_view policy =
        "SET SESSION autocommit=1, SESSION sql_mode=IF(FIND_IN_SET('STRICT_ALL_TABLES',@@session.sql_mode),"
        "@@session.sql_mode,CONCAT_WS(',',NULLIF(@@session.sql_mode,''),'STRICT_ALL_TABLES')),"
        "SESSION transaction_isolation=";
    static const std::string committed = std::string(policy) + "'READ-COMMITTED'";
    static const std::string serial = std::string(policy) + "'SERIALIZABLE'";
    if (pool->isolation == MysqlPool::Isolation::Maintenance) {
      static const auto maintenance = committed + ", SESSION innodb_lock_wait_timeout=1";
      return Control(maintenance.c_str());
    }
    return Control((pool->isolation == MysqlPool::Isolation::Serializable ? serial : committed).c_str());
  }
};

MysqlPool::MysqlPool(MetaStoreOptions options, Isolation isolation)
    : state_(std::make_shared<MysqlPoolState>(std::move(options), isolation)) {}
MysqlPool::~MysqlPool() {
  std::lock_guard lock(state_->mutex);
  state_->closed = true;
  state_->available.notify_all();
}
bool MysqlPool::Saturated() const {
  std::lock_guard lock(state_->mutex);
  return state_->idle.empty() && state_->open >= state_->options.pool_size;
}
Result MysqlPool::Acquire(std::unique_ptr<SqlSession>& out) {
  if (out) return {Code::kInvalidArgument, "output already holds a SQL lease"};
  std::unique_ptr<MysqlSession> lease;
  auto result = Acquire(lease);
  if (result.ok()) out = std::move(lease);
  return result;
}
Result MysqlPool::Acquire(std::unique_ptr<MysqlSession>& out) {
  if (out) return {Code::kInvalidArgument, "output already holds a MySQL lease"};
  auto state = state_;
  auto valid = state->options.Validate();
  if (!valid.ok()) return valid;
  if (state->options.backend != "mysql") return {Code::kInvalidArgument, "MySQL driver requires the mysql backend"};
  if (!MysqlDriver::Ready()) return {Code::kUnavailable, "initializing MySQL client"};
  auto lease = std::unique_ptr<MysqlSession>(new MysqlSession(std::make_unique<MysqlSession::Impl>(state)));
  auto& impl = *lease->impl_;
  {
    std::unique_lock lock(state->mutex);
    if (!state->available.wait_for(lock, state->options.pool_wait, [&] {
          return state->closed || !state->idle.empty() || state->open < state->options.pool_size;
        })) {
      lock.unlock();
      state->Failed(MysqlPoolState::PoolWait, Code::kBusy, 0, 0);
      return {Code::kBusy, "MySQL connection pool wait expired"};
    }
    if (state->closed) return {Code::kUnavailable, "MySQL pool closed"};
    if (!state->idle.empty()) {
      impl.handle = std::move(state->idle.back());
      state->idle.pop_back();
    } else {
      ++state->open;
    }
  }
  {
    if (impl.handle) impl.stage = MysqlPoolState::Reset;
    auto result = impl.handle ? impl.Configure() : impl.Connect();
    if (!result.ok()) {
      impl.handle.reset();
      std::lock_guard lock(state->mutex);
      --state->open;
      state->available.notify_one();
      return result;
    }
    state->Recovered(impl.stage);
  }
  out = std::move(lease);
  return {};
}
MysqlSession::MysqlSession(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
MysqlSession::~MysqlSession() {
  if (!impl_->handle) return;
  auto& state = *impl_->pool;
  // Release InnoDB transactions and connection-scoped locks even if this handle stays idle forever.
  // No network call runs under the pool mutex. A failed reset permanently retires the connection.
  if (!impl_->discard && mysql_reset_connection(impl_->handle.get())) {
    impl_->discard = true;
    state.Failed(MysqlPoolState::Reset, Code::kUnavailable, mysql_errno(impl_->handle.get()),
                 mysql_thread_id(impl_->handle.get()));
  }
  std::lock_guard lock(state.mutex);
  if (impl_->discard || state.closed)
    --state.open;
  else {
    try {
      state.idle.push_back(std::move(impl_->handle));
    } catch (const std::bad_alloc&) {
      --state.open;
    }
  }
  state.available.notify_one();
}
void MysqlSession::Discard() noexcept { impl_->discard = true; }
bool MysqlSession::InTransaction() const noexcept { return impl_->transaction; }
Result MysqlSession::CheckAuthority() {
  static const std::string sql = "SELECT " + SqlDialect(false).Authority();
  SqlRows rows;
  auto status = Query(sql, {}, rows);
  return status.ok() ? CheckAuthority(rows) : status;
}
Result MysqlSession::CheckAuthority(const SqlRows& rows) {
  if (!rows.empty() && !rows.front().empty() && rows.front()[0] == "primary") {
    impl_->pool->Recovered(MysqlPoolState::Authority);
    return {};
  }
  const char* reason = "invalid_primary_state";
  if (!rows.empty() && !rows.front().empty()) {
    const auto& value = rows.front()[0];
    if (value == "read_only")
      reason = "read_only";
    else if (value == "redo_not_durable")
      reason = "redo_not_durable";
    else if (value == "binlog_not_durable")
      reason = "binlog_not_durable";
  }
  impl_->pool->Failed(MysqlPoolState::Authority, Code::kUnavailable, 0, mysql_thread_id(impl_->handle.get()), reason);
  if (InTransaction()) impl_->failed = true;
  return {Code::kUnavailable, std::string("MySQL primary cannot serve metadata: ") + reason};
}
Result MysqlSession::Savepoint() {
  if (!impl_->transaction || impl_->failed || impl_->discard) return {Code::kConflict, "no usable MySQL transaction"};
  impl_->stage = MysqlPoolState::Savepoint;
  return impl_->Control("SAVEPOINT kyte_changes");
}
Result MysqlSession::RollbackToSavepoint() {
  if (!impl_->transaction || impl_->failed || impl_->discard) return {Code::kConflict, "no usable MySQL transaction"};
  impl_->stage = MysqlPoolState::Savepoint;
  return impl_->Control("ROLLBACK TO SAVEPOINT kyte_changes");
}
Result MysqlSession::Begin(bool serializable_once) {
  return Begin(serializable_once ? Isolation::Serializable : Isolation::SessionDefault);
}
Result MysqlSession::Begin(Isolation isolation) {
  if (impl_->transaction || impl_->discard) return {Code::kConflict, "MySQL session cannot begin a transaction"};
  impl_->stage = MysqlPoolState::Begin;
  if (isolation != Isolation::SessionDefault) {
    // @@ without SESSION changes only the next transaction. InnoDB requires row-capable binary logging
    // for read-committed writes. A statement-logged primary keeps serializable isolation.
    const char* sql = "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE";
    if (isolation == Isolation::RepeatableRead) sql = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ";
    if (isolation == Isolation::ReadCommittedWrite)
      sql =
          "SET @@transaction_isolation=IF(@@log_bin AND @@session.binlog_format='STATEMENT',"
          "'SERIALIZABLE','READ-COMMITTED')";
    auto result = impl_->Control(sql);
    if (!result.ok()) return result;
  }
  auto result = impl_->Control("START TRANSACTION");
  // A failed START may leave a one-shot isolation override armed for the next pool user.
  if (!result.ok() && isolation != Isolation::SessionDefault) impl_->discard = true;
  impl_->transaction = result.ok();
  return result;
}
Result MysqlSession::Commit() {
  if (!impl_->transaction || impl_->failed || impl_->discard)
    return {Code::kConflict, "MySQL transaction cannot commit"};
  impl_->stage = MysqlPoolState::Commit;
  auto result = impl_->Control("COMMIT", true);
  if (result.ok()) {
    impl_->transaction = false;
    impl_->pool->Recovered(MysqlPoolState::Commit);
  }
  return result;
}
Result MysqlSession::Rollback() {
  if (!impl_->transaction) return {Code::kConflict, "no active MySQL transaction"};
  if (impl_->discard) return {Code::kUnavailable, "MySQL connection lost"};
  impl_->stage = MysqlPoolState::Rollback;
  auto result = impl_->Control("ROLLBACK");
  if (result.ok())
    impl_->transaction = impl_->failed = false;
  else
    impl_->discard = true;
  return result;
}
Result MysqlSession::QueryBound(std::string_view sql, std::span<const SqlParam> params, SqlRows& rows) {
  if (!MysqlDriver::Is(MysqlDriver::Verb(sql), "SELECT"))
    return {Code::kInvalidArgument, "MySQL query requires a SELECT statement"};
  impl_->stage = MysqlPoolState::Query;
  SqlRows result;
  auto status = Execute(sql, params, &result, nullptr);
  if (status.ok())
    rows = std::move(result);
  else if (impl_->transaction)
    impl_->failed = true;
  return status;
}
Result MysqlSession::WriteBound(std::string_view sql, std::span<const SqlParam> params, uint64_t* affected) {
  const auto verb = MysqlDriver::Verb(sql);
  if (!MysqlDriver::Is(verb, "INSERT") && !MysqlDriver::Is(verb, "UPDATE") && !MysqlDriver::Is(verb, "DELETE") &&
      !MysqlDriver::Is(verb, "REPLACE"))
    return {Code::kInvalidArgument, "MySQL write requires a DML statement"};
  impl_->stage = MysqlPoolState::Write;
  auto status = Execute(sql, params, nullptr, affected);
  if (!status.ok() && impl_->transaction) impl_->failed = true;
  return status;
}
Result MysqlSession::Admin(std::string_view sql) {
  if (InTransaction()) return {Code::kConflict, "MySQL administrative SQL requires a separate lease"};
  const auto verb = MysqlDriver::Verb(sql);
  if (!MysqlDriver::Is(verb, "CREATE") && !MysqlDriver::Is(verb, "ALTER") && !MysqlDriver::Is(verb, "KILL"))
    return {Code::kInvalidArgument, "unsupported MySQL administrative statement"};
  impl_->stage = MysqlPoolState::Admin;
  return Execute(sql, {}, nullptr, nullptr);
}
Result MysqlSession::Execute(std::string_view sql, std::span<const SqlParam> params, SqlRows* output,
                             uint64_t* affected) {
  if (impl_->discard || impl_->failed) return {Code::kUnavailable, "MySQL session requires rollback or replacement"};
  auto* conn = impl_->handle.get();
  std::unique_ptr<MYSQL_STMT, decltype(&mysql_stmt_close)> stmt(mysql_stmt_init(conn), mysql_stmt_close);
  if (!stmt) return impl_->Error(mysql_errno(conn), mysql_error(conn));
  auto* s = stmt.get();
  const auto error = [&](bool uncertain = false) {
    // An unbuffered fetch can receive a server error on the connection before the statement has a diagnostic.
    // Read both handles at the point of failure, before closing the statement or rolling back the transaction.
    const auto native = mysql_stmt_errno(s);
    if (native) return impl_->Error(native, mysql_stmt_error(s), uncertain);
    return impl_->Error(mysql_errno(conn), mysql_error(conn), uncertain);
  };
  if (mysql_stmt_prepare(s, sql.data(), sql.size())) return error();
  if (mysql_stmt_param_count(s) != params.size()) return {Code::kInvalidArgument, "MySQL parameter count mismatch"};
  std::vector<MYSQL_BIND> input(params.size());
  size_t i = 0;
  for (const auto& param : params) {
    auto& b = input[i++];
    if (auto n = std::get_if<uint64_t>(&param)) {
      b.buffer_type = MYSQL_TYPE_LONGLONG;
      b.buffer = const_cast<uint64_t*>(n);
      b.is_unsigned = 1;
    } else if (auto v = std::get_if<std::string_view>(&param)) {
      b.buffer_type = MYSQL_TYPE_STRING;
      b.buffer = const_cast<char*>(v->empty() ? "" : v->data());
      b.buffer_length = v->size();
    } else if (auto bytes = std::get_if<SqlBytes>(&param)) {
      b.buffer_type = MYSQL_TYPE_BLOB;
      b.buffer = const_cast<char*>(bytes->value.empty() ? "" : bytes->value.data());
      b.buffer_length = bytes->value.size();
    } else if (std::holds_alternative<std::nullptr_t>(param)) {
      b.buffer_type = MYSQL_TYPE_NULL;
    } else {
      return {Code::kUnsupported, "PostgreSQL byte arrays are unavailable on MySQL"};
    }
  }
  if (!input.empty() && mysql_stmt_bind_param(s, input.data())) return error();
  if ((mysql_stmt_field_count(s) != 0) != (output != nullptr))
    return {Code::kInvalidArgument, "MySQL operation and result shape disagree"};
  if (mysql_stmt_execute(s)) return error(!output && !impl_->transaction);
  if (!output) {
    if (affected) *affected = mysql_stmt_affected_rows(s);
    return {};
  }
  struct Field {
    std::array<char, 128> bytes;  // Inline result buffer for this column.
    unsigned long length = 0;     // Actual column length reported by MySQL.
    my_bool null = 0;             // MySQL returned SQL NULL for this column.
  };
  std::vector<Field> fields(mysql_stmt_field_count(s));
  std::vector<MYSQL_BIND> bindings(fields.size());
  for (i = 0; i < fields.size(); ++i) {
    auto& b = bindings[i];
    b.buffer_type = MYSQL_TYPE_STRING;
    b.buffer = fields[i].bytes.data();
    b.buffer_length = fields[i].bytes.size();
    b.length = &fields[i].length;
    b.is_null = &fields[i].null;
  }
  if (mysql_stmt_bind_result(s, bindings.data())) return error();
  for (;;) {
    auto fetched = mysql_stmt_fetch(s);
    if (fetched == MYSQL_NO_DATA) return {};
    if (fetched && fetched != MYSQL_DATA_TRUNCATED) return error();
    auto& row = output->emplace_back(fields.size());
    for (i = 0; i < fields.size(); ++i) {
      const auto& field = fields[i];
      if (field.null) continue;
      if (field.length <= field.bytes.size())
        row[i].emplace(field.bytes.data(), field.length);
      else {
        auto& value = row[i].emplace(field.length, '\0');
        MYSQL_BIND large = bindings[i];
        large.buffer = value.data();
        large.buffer_length = value.size();
        if (mysql_stmt_fetch_column(s, &large, i, 0)) return error();
      }
    }
  }
}
}  // namespace kyte::metastore
