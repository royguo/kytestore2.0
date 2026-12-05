#include "session.h"

#include <arpa/inet.h>
#include <libpq-fe.h>
#include <poll.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <climits>
#include <condition_variable>
#include <mutex>

#include "common/log.h"
#include "common/system_util.h"
#include "common/text.h"

namespace kyte::metastore {
using PgHandle = std::unique_ptr<PGconn, decltype(&PQfinish)>;
using PgResult = std::unique_ptr<PGresult, decltype(&PQclear)>;

struct PgIdleConnection {
  static constexpr std::array kBatchNames{"kyte_kv_0", "kyte_kv_1"};  // Backend-local names for the two hot forms.
  using BatchPlans = std::array<std::string, kBatchNames.size()>;
  PgHandle handle;   // Pooled physical connection, exclusively leased to one caller at a time.
  BatchPlans plans;  // Exact prepared SQL indexed by kBatchNames. An empty slot is available for preparation.
};

struct PgPoolState {
  MetaStoreOptions options;                   // Immutable endpoint, driver deadlines and connection budget.
  PoolIsolation isolation;                    // Default transaction isolation for this pool.
  std::mutex mutex;                           // Protects idle connections and the slot count.
  std::condition_variable ready;              // Wakes one waiter on connection return or retirement.
  std::vector<PgIdleConnection> idle;         // Idle backends and the statements retained on each connection.
  unsigned waiting = 0, peak_waiting = 0;     // Current and peak blocked checkouts, protected by mutex.
  unsigned slots = 0;                         // Live connections plus reservations still opening.
  std::atomic<uint64_t> waits{0};             // Checkouts that reached a full pool.
  std::atomic<uint64_t> wait_us{0};           // Cumulative slot wait time from completed waits.
  std::atomic<uint64_t> timeouts{0};          // Slot waits that expired.
  std::atomic<uint64_t> serialization{0};     // Explicit SQLSTATE 40001 responses.
  std::atomic<uint64_t> deadlocks{0};         // Explicit SQLSTATE 40P01 responses.
  kytestore::logging::RateLimit warnings[4];  // Separate connect, query, commit and authority warning budgets.
  PgPoolState(const MetaStoreOptions& config, PoolIsolation mode) : options(config), isolation(mode) {}
  void Warn(unsigned stage, const char* operation, Code code, const char* state) {
    if (warnings[stage].Allow(kytestore::SystemUtil::MonotonicNanos(), 30000000000ULL))
      LOG(WARNING, "postgres stage=%s host=%s port=%u database=%s code=%s sqlstate=%s", operation, options.host.c_str(),
          unsigned(options.Port()), options.database.c_str(), kytestore::client::CodeName(code), state);
  }
};

class PgSession final : public SqlSession {
  struct AtomicCall {
    uint64_t timeout_us;     // Remaining caller budget at submission, in microseconds.
    bool submitted = false;  // A transport error from this point may hide a committed mutation.
    bool inserted = false;   // Trusted only after the final ReadyForQuery confirms autocommit.
  };

 public:
  explicit PgSession(std::shared_ptr<PgPoolState> pool) : pool_(std::move(pool)) {}
  ~PgSession() override {
    if (!reserved_) return;
    // A session lock or a caller's SET must never escape the lease. DISCARD ALL requires an idle transaction.
    if (conn_ && !discard_) {
      try {
        if (PQtransactionStatus(conn_.get()) != PQTRANS_IDLE) discard_ = !Control("ROLLBACK").ok();
        if (!discard_ && needs_reset_) {
          discard_ = !Control("DISCARD ALL").ok();
          batch_plans_ = {};
        }
      } catch (...) {
        discard_ = true;
      }
    }
    std::lock_guard lock(pool_->mutex);
    if (conn_ && !discard_)
      pool_->idle.push_back({std::move(conn_), std::move(batch_plans_)});  // Capacity reserved before checkout.
    else
      --pool_->slots;
    pool_->ready.notify_one();
  }
  Result Open() {
    const auto& c = pool_->options;
    {
      std::unique_lock lock(pool_->mutex);
      const auto available = [&] { return !pool_->idle.empty() || pool_->slots < c.pool_size; };
      if (!available()) {
        pool_->waits.fetch_add(1, std::memory_order_relaxed);
        const auto start = Clock::now();
        pool_->peak_waiting = std::max(++pool_->waiting, pool_->peak_waiting);
        const bool acquired = pool_->ready.wait_until(lock, start + c.pool_wait, available);
        --pool_->waiting;
        pool_->wait_us.fetch_add(std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count(),
                                 std::memory_order_relaxed);
        if (!acquired) {
          pool_->timeouts.fetch_add(1, std::memory_order_relaxed);
          return {Code::kBusy, "PostgreSQL pool wait expired"};
        }
      }
      if (!pool_->idle.empty()) {
        conn_ = std::move(pool_->idle.back().handle);
        batch_plans_ = std::move(pool_->idle.back().plans);
        pool_->idle.pop_back();
        reserved_ = true;
        return {};
      }
      pool_->idle.reserve(pool_->slots + 1);
      ++pool_->slots;
      reserved_ = true;
    }
    // Every checkout inherits these startup settings, including after DISCARD ALL. Pin the schema and cap server
    // execution as well as socket waits. A TLS CA enables certificate and endpoint verification.
    const auto port = std::to_string(c.Port()), timeout = std::to_string(c.io_timeout_seconds);
    auto settings = "-c search_path=public -c client_min_messages=warning -c statement_timeout=" + timeout + "s";
    if (pool_->isolation == PoolIsolation::Serializable) settings += " -c default_transaction_isolation=serializable";
    if (pool_->isolation == PoolIsolation::Maintenance) settings += " -c lock_timeout=1s";
    const char* keys[]{"host",        "port",    "dbname",           "user", "password", "connect_timeout", "sslmode",
                       "sslrootcert", "options", "application_name", nullptr};
    const char* values[]{c.host.c_str(),
                         port.c_str(),
                         c.database.c_str(),
                         c.user.c_str(),
                         c.password.c_str(),
                         timeout.c_str(),
                         c.tls_ca.empty() ? "prefer" : "verify-full",
                         c.tls_ca.empty() ? nullptr : c.tls_ca.c_str(),
                         settings.c_str(),
                         "kytestore",
                         nullptr};
    conn_.reset(PQconnectdbParams(keys, values, 0));
    if (!conn_ || PQstatus(conn_.get()) != CONNECTION_OK || PQsetnonblocking(conn_.get(), 1)) {
      discard_ = true;
      pool_->Warn(0, "connect", Code::kUnavailable, "connection");
      std::string reason = conn_ ? PQerrorMessage(conn_.get()) : "libpq could not allocate a connection";
      reason.erase(reason.find_last_not_of("\r\n") + 1);
      return {Code::kUnavailable, "could not open PostgreSQL connection: " + reason};
    }
    if (!c.tls_ca.empty() && !PQsslInUse(conn_.get())) {
      discard_ = true;
      return {Code::kUnavailable, "PostgreSQL TLS verification required"};
    }
    return {};
  }
  bool Postgres() const noexcept override { return true; }
  bool InTransaction() const noexcept override { return transaction_; }
  void Discard() noexcept override { discard_ = true; }

  Result QueryBound(std::string_view sql, std::span<const SqlParam> params, SqlRows& rows) override {
    if (!sql.starts_with("SELECT ")) return {Code::kInvalidArgument, "PostgreSQL query requires SELECT"};
    return Execute(sql, params, &rows, nullptr);
  }
  Result QueryBytesBound(std::string_view sql, std::span<const SqlParam> params, SqlRows& rows) override {
    if (!sql.starts_with("SELECT ")) return {Code::kInvalidArgument, "PostgreSQL binary query requires SELECT"};
    return Execute(sql, params, &rows, nullptr, false, false, true);
  }
  Result WriteBound(std::string_view sql, std::span<const SqlParam> params, uint64_t* affected) override {
    if (!sql.starts_with("INSERT ") && !sql.starts_with("UPDATE ") && !sql.starts_with("DELETE "))
      return {Code::kInvalidArgument, "PostgreSQL write requires DML"};
    return Execute(sql, params, nullptr, affected, !transaction_);
  }
  Result WriteReturning(std::string_view sql, SqlParams params, SqlRows& rows) override {
    if (!transaction_ || !sql.starts_with("WITH "))
      return {Code::kInvalidArgument, "returning CTE requires an open PostgreSQL transaction"};
    return Execute(sql, params, &rows, nullptr);
  }
  Result WriteKeyValues(const SqlKeyValueStatement& statement, uint64_t namespace_id,
                        std::span<const SqlKeyValue> rows) override {
    if (rows.empty()) return {};
    if (!transaction_ || failed_ || discard_) return {Code::kConflict, "key/value batch requires a usable transaction"};
    // Both columns come from the same rows. Empty values stay distinct from NULL, including within an UPSERT.
    std::string keys, bodies;
    auto status = EncodeByteArray(
        rows, [](const auto& row) -> std::string_view { return row.key; }, keys);
    if (!status.ok()) return status;
    status = EncodeByteArray(
        rows, [](const auto& row) -> std::string_view { return row.value; }, bodies);
    if (!status.ok()) return status;
    if (keys.size() + bodies.size() > INT_MAX - 128) return {Code::kInvalidArgument, "PostgreSQL batch is too large"};
    const auto scope = std::to_string(namespace_id);
    const char* values[]{scope.c_str(), keys.data(), bodies.data()};
    const int lengths[]{0, static_cast<int>(keys.size()), static_cast<int>(bodies.size())};
    constexpr int formats[]{0, 1, 1};
    constexpr Oid types[]{1700, 1001, 1001};  // NUMERIC and two binary BYTEAARRAY parameters.
    const auto deadline = Clock::now() + std::chrono::seconds(pool_->options.io_timeout_seconds);
    const char* name = nullptr;
    for (size_t i = 0; i < batch_plans_.size(); ++i) {
      auto& plan = batch_plans_[i];
      if (plan == statement.postgres) {
        name = PgIdleConnection::kBatchNames[i];
        break;
      }
      if (!plan.empty()) continue;
      // Allocate before submitting Parse. Publish the cache entry only after its acknowledgement.
      std::string sql = statement.postgres;
      name = PgIdleConnection::kBatchNames[i];
      if (!PQsendPrepare(conn_.get(), name, sql.c_str(), 3, types)) return BatchSendFailure();
      PgResult parsed{nullptr, PQclear};
      status = Receive(deadline, false, parsed);
      if (!status.ok()) return status;
      plan = std::move(sql);
      break;
    }
    if (Clock::now() >= deadline) return {Code::kDeadlineExceeded, "PostgreSQL batch deadline before execution"};
    // Other table shapes can use the same bounded connection without evicting a hot plan or replaying a mutation.
    const int sent =
        name ? PQsendQueryPrepared(conn_.get(), name, 3, values, lengths, formats, 0)
             : PQsendQueryParams(conn_.get(), statement.postgres.c_str(), 3, types, values, lengths, formats, 0);
    if (!sent) return BatchSendFailure();
    PgResult result{nullptr, PQclear};
    status = Receive(deadline, false, result);
    if (status.ok()) wrote_batch_ = true;
    return status;
  }
  Result CallAtomic(std::string_view sql, std::span<const SqlParam> params, uint64_t timeout_us,
                    bool& inserted) override {
    inserted = false;
    if (transaction_ || needs_reset_ || !sql.starts_with("CALL "))
      return {Code::kConflict, "atomic procedure requires a fresh PostgreSQL lease"};
    if (!timeout_us) return {Code::kDeadlineExceeded, "atomic procedure deadline expired before submission"};
    AtomicCall call{timeout_us};
    try {
      auto result = Execute(sql, params, nullptr, nullptr, true, false, false, &call);
      if (result.ok()) inserted = call.inserted;
      return result;
    } catch (const std::bad_alloc&) {
      if (!call.submitted) return {Code::kOutOfMemory, {}};
      discard_ = true;
      return kytestore::client::UnknownMutation({Code::kOutOfMemory, {}});
    }
  }
  Result Admin(std::string_view sql) override {
    if (transaction_) return {Code::kConflict, "schema DDL requires a separate PostgreSQL lease"};
    if (!sql.starts_with("CREATE ") && !sql.starts_with("ALTER "))
      return {Code::kInvalidArgument, "unsupported PostgreSQL administrative statement"};
    return Execute(sql, {}, nullptr, nullptr, true);
  }
  Result Begin(Isolation mode) override {
    if (transaction_ || discard_) return {Code::kConflict, "PostgreSQL session cannot start a transaction"};
    wrote_batch_ = false;
    if (mode == Isolation::SessionDefault)
      mode = pool_->isolation == PoolIsolation::Serializable ? Isolation::Serializable : Isolation::ReadCommittedWrite;
    auto sql = mode == Isolation::Serializable     ? "BEGIN ISOLATION LEVEL SERIALIZABLE"
               : mode == Isolation::RepeatableRead ? "BEGIN ISOLATION LEVEL REPEATABLE READ"
                                                   : "BEGIN ISOLATION LEVEL READ COMMITTED";
    auto result = Control(sql);
    transaction_ = result.ok();
    return result;
  }
  Result Savepoint() override { return InUsableTransaction("SAVEPOINT kyte_changes"); }
  Result RollbackToSavepoint() override { return InUsableTransaction("ROLLBACK TO SAVEPOINT kyte_changes"); }
  Result Commit() override {
    if (!transaction_ || failed_ || discard_) return {Code::kConflict, "PostgreSQL transaction cannot commit"};
    auto result = Execute("COMMIT", {}, nullptr, nullptr, true);
    if (result.ok()) transaction_ = false;
    return result;
  }
  Result CommitTransactionLocal() override {
    auto result = Commit();
    // This lease used only repository-owned transaction-local effects. Keep its two plans after confirmed COMMIT.
    // Generic leases, rollbacks and later generic statements still require DISCARD ALL.
    if (result.ok() && wrote_batch_) needs_reset_ = false;
    return result;
  }
  Result Rollback() override {
    if (!transaction_) return {Code::kConflict, "no PostgreSQL transaction to roll back"};
    auto result = Control("ROLLBACK");
    if (result.ok()) transaction_ = failed_ = false;
    return result;
  }
  Result CheckAuthority() override {
    static const std::string sql = "SELECT " + SqlDialect(true).Authority();
    SqlRows rows;
    auto result = Query(sql, {}, rows);
    return result.ok() ? CheckAuthority(rows) : result;
  }
  Result CheckAuthority(const SqlRows& rows) override {
    if (!rows.empty() && !rows[0].empty() && rows[0][0] == "primary") return {};
    if (transaction_) failed_ = true;
    const char* reason =
        !rows.empty() && !rows[0].empty() && rows[0][0] == "read_only" ? "read_only" : "wal_not_durable";
    pool_->Warn(3, "authority", Code::kUnavailable, reason);
    return {Code::kUnavailable, std::string("PostgreSQL primary cannot serve metadata: ") + reason};
  }

 private:
  using Clock = std::chrono::steady_clock;
  Result InUsableTransaction(const char* sql) {
    if (!transaction_ || failed_ || discard_) return {Code::kConflict, "no usable PostgreSQL transaction"};
    return Control(sql);
  }
  Result Control(const char* sql) { return Execute(sql, {}, nullptr, nullptr, false, true); }
  Result BatchSendFailure() {
    discard_ = true;
    return Failure(Code::kUnavailable, "PostgreSQL batch send failed", "connection", false);
  }
  Result Failure(Code code, std::string message, const char* state, bool uncertain) {
    if (transaction_) failed_ = true;
    if (uncertain) {
      discard_ = true;
      auto result = kytestore::client::UnknownMutation({code, std::move(message)});
      pool_->Warn(2, "mutation", result.code, state);
      return result;
    }
    if (code != Code::kAlreadyExists && code != Code::kNotFound) pool_->Warn(1, "statement", code, state);
    return {code, std::move(message)};
  }
  Result SqlError(PGresult* result, bool mutation) {
    const char* raw = PQresultErrorField(result, PG_DIAG_SQLSTATE);
    const std::string_view state = raw ? raw : "";
    const bool disconnected = state.empty() || state.starts_with("08") || state == "57P01" || state == "57P02" ||
                              PQstatus(conn_.get()) == CONNECTION_BAD;
    if (disconnected) discard_ = true;
    Code code = Code::kIoError;
    if (disconnected || state == "25006" || state == "57P03" || state == "55000" || state == "42501")
      code = Code::kUnavailable;
    else if (state == "40001" || state == "40P01" || state == "55P03")
      code = Code::kBusy;
    else if (state == "53200")
      code = Code::kOutOfMemory;  // The backend explicitly rejected this command before acknowledging it.
    else if (state == "57014")
      code = Code::kDeadlineExceeded;
    else if (state == "23505")
      code = Code::kAlreadyExists;
    else if (state == "XX001")
      code = Code::kCorruption;
    else if (state == "42P01" || state == "42883")
      code = Code::kNotFound;
    else if (state.starts_with("22") || state.starts_with("23"))
      code = Code::kInvalidArgument;
    const char* detail = PQresultErrorField(result, PG_DIAG_MESSAGE_PRIMARY);
    auto failure =
        Failure(code, "PostgreSQL " + std::string(state) + ": " + (detail ? detail : "connection lost"),
                raw ? raw : "connection", mutation && (disconnected || state == "40003" || code == Code::kIoError));
    // A serialization or deadlock victim has definitively aborted. Distinguish it from a lock wait, pool saturation
    // and an ambiguous COMMIT so an idempotent control RPC can replay the whole operation on the same endpoint.
    if (failure.code == Code::kBusy && (state == "40001" || state == "40P01")) {
      failure.cause = Code::kConflict;
      (state == "40001" ? pool_->serialization : pool_->deadlocks).fetch_add(1, std::memory_order_relaxed);
    }
    return failure;
  }
  // One deadline covers sending, waiting for locks and draining the final protocol message. An incomplete exchange
  // retires the connection. Only loss of an autocommit mutation or COMMIT reply can leave a durable outcome unknown.
  Result Wait(short events, Clock::time_point deadline, bool mutation) {
    pollfd fd{PQsocket(conn_.get()), events, 0};
    for (;;) {
      auto left = std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()).count();
      if (left <= 0) {
        discard_ = true;
        return Failure(Code::kDeadlineExceeded, "PostgreSQL socket deadline exceeded", "timeout", mutation);
      }
      int ready = poll(&fd, 1, static_cast<int>(std::min<int64_t>(left, INT_MAX)));
      if (ready > 0 && fd.revents & events) return {};
      if (!ready || (ready < 0 && errno == EINTR)) continue;
      discard_ = true;
      return Failure(Code::kUnavailable, "PostgreSQL socket disconnected", "connection", mutation);
    }
  }
  // Repository statements use '?' for a bind slot. Quoted SQL literals and identifiers are copied verbatim.
  static std::string NumberParameters(std::string_view sql) {
    std::string out;
    out.reserve(sql.size());
    char quote = 0;
    unsigned next = 0;
    for (char c : sql) {
      if (c == '\'' || c == '"') {
        if (!quote)
          quote = c;
        else if (quote == c)
          quote = 0;
      }
      if (!quote && c == '?') {
        out.push_back('$');
        kytestore::text::AppendDecimal(out, ++next);
      } else
        out.push_back(c);
    }
    return out;
  }
  // Encode one dimension of non-NULL BYTEA elements in the PostgreSQL binary array wire format.
  template <class Row, class Column>
  static Result EncodeByteArray(std::span<const Row> rows, Column column, std::string& encoded) {
    if (rows.size() > (INT_MAX - 20) / 4) return {Code::kInvalidArgument, "PostgreSQL array is too large"};
    size_t bytes = 20 + 4 * rows.size();
    for (const auto& row : rows) {
      if (column(row).size() > INT_MAX - bytes) return {Code::kInvalidArgument, "PostgreSQL array is too large"};
      bytes += column(row).size();
    }
    encoded.reserve(bytes);
    const auto word = [&](uint32_t value) {
      const auto network = htonl(value);
      encoded.append(reinterpret_cast<const char*>(&network), sizeof(network));
    };
    word(1);  // One dimension, no NULLs, BYTEAOID, element count and one-based lower bound.
    word(0);
    word(17);
    word(static_cast<uint32_t>(rows.size()));
    word(1);
    for (const auto& row : rows) {
      const auto value = column(row);
      word(static_cast<uint32_t>(value.size()));
      encoded.append(value);
    }
    return {};
  }
  Result Receive(Clock::time_point deadline, bool mutation, PgResult& result) {
    for (int pending; (pending = PQflush(conn_.get())) != 0;) {
      if (pending < 0) {
        discard_ = true;
        return Failure(Code::kUnavailable, "PostgreSQL flush failed", "connection", mutation);
      }
      auto status = Wait(POLLOUT, deadline, mutation);
      if (!status.ok()) return status;
    }
    for (;;) {
      while (PQisBusy(conn_.get())) {
        auto status = Wait(POLLIN, deadline, mutation);
        if (!status.ok()) return status;
        if (!PQconsumeInput(conn_.get())) {
          discard_ = true;
          return Failure(Code::kUnavailable, "PostgreSQL receive failed", "connection", mutation);
        }
      }
      PgResult next{PQgetResult(conn_.get()), PQclear};
      if (!next) break;
      result = std::move(next);
    }
    if (!result) {
      discard_ = true;
      return Failure(Code::kUnavailable, "missing PostgreSQL response", "connection", mutation);
    }
    const auto status = PQresultStatus(result.get());
    if (status != PGRES_COMMAND_OK && status != PGRES_TUPLES_OK) return SqlError(result.get(), mutation);
    return {};
  }
  Result Execute(std::string_view sql, std::span<const SqlParam> params, SqlRows* rows, uint64_t* affected,
                 bool mutation = false, bool control = false, bool binary_rows = false, AtomicCall* atomic = nullptr) {
    if (discard_ || (failed_ && !control)) return {Code::kUnavailable, "PostgreSQL session requires rollback"};
    // Generic SQL can acquire session locks or change settings. A local CALL or a confirmed catalog batch
    // may return a clean connection. Every subsequent generic operation requires a reset again.
    if (!atomic) needs_reset_ = true;
    if (params.size() > 65535) return {Code::kInvalidArgument, "too many PostgreSQL parameters"};
    std::vector<std::string> text(params.size());
    std::vector<const char*> values(params.size());
    std::vector<int> lengths(params.size()), formats(params.size());
    std::vector<Oid> types(params.size());
    for (size_t i = 0; i < params.size(); ++i) {
      if (auto* bytes = std::get_if<SqlBytes>(&params[i])) {
        if (bytes->value.size() > INT_MAX) return {Code::kInvalidArgument, "PostgreSQL parameter too large"};
        types[i] = 17;  // BYTEAOID, binary wire format also preserves empty non-NULL values.
        formats[i] = 1;
        values[i] = bytes->value.empty() ? "" : bytes->value.data();
        lengths[i] = static_cast<int>(bytes->value.size());
      } else if (auto* array = std::get_if<SqlByteArray>(&params[i])) {
        auto status = EncodeByteArray(
            array->values, [](std::string_view value) { return value; }, text[i]);
        if (!status.ok()) return status;
        types[i] = 1001;  // BYTEAARRAYOID. Each element carries its own binary length.
        formats[i] = 1;
        values[i] = text[i].data();
        lengths[i] = static_cast<int>(text[i].size());
      } else if (!std::holds_alternative<std::nullptr_t>(params[i])) {
        if (auto* number = std::get_if<uint64_t>(&params[i]))
          kytestore::text::AppendDecimal(text[i], *number);
        else {
          auto value = std::get<std::string_view>(params[i]);
          if (value.find('\0') != value.npos)
            return {Code::kInvalidArgument, "use a binary PostgreSQL parameter for NUL"};
          text[i] = value;
        }
        values[i] = text[i].c_str();
      }
    }
    const auto statement = NumberParameters(sql);
    const auto deadline =
        Clock::now() + std::chrono::microseconds(std::min(atomic ? atomic->timeout_us : UINT64_MAX,
                                                          uint64_t(pool_->options.io_timeout_seconds) * 1'000'000));
    if (atomic) atomic->submitted = true;
    if (!PQsendQueryParams(conn_.get(), statement.c_str(), static_cast<int>(params.size()), types.data(), values.data(),
                           lengths.data(), formats.data(), binary_rows ? 1 : 0)) {
      discard_ = true;
      return Failure(Code::kUnavailable, "PostgreSQL send failed", "connection", mutation);
    }
    PgResult result{nullptr, PQclear};
    auto received = Receive(deadline, mutation, result);
    if (!received.ok()) return received;
    const auto status = PQresultStatus(result.get());
    if (atomic) {
      // CommandComplete may precede the implicit commit. Return the decision only after ReadyForQuery
      // confirms the connection is idle. An unusable or incomplete reply cannot prove a rollback.
      if (PQstatus(conn_.get()) != CONNECTION_OK || PQtransactionStatus(conn_.get()) != PQTRANS_IDLE ||
          status != PGRES_TUPLES_OK || PQntuples(result.get()) != 1 || PQnfields(result.get()) != 1 ||
          PQftype(result.get(), 0) != 16 || PQgetisnull(result.get(), 0, 0))
        return Failure(Code::kProtocolError, "incomplete PostgreSQL autocommit result", "protocol", true);
      const auto* value = PQgetvalue(result.get(), 0, 0);
      if (PQgetlength(result.get(), 0, 0) != 1 || (*value != 't' && *value != 'f'))
        return Failure(Code::kProtocolError, "invalid PostgreSQL autocommit acknowledgement", "protocol", true);
      atomic->inserted = *value == 't';
      return {};
    }
    if (affected) {
      const char* count = PQcmdTuples(result.get());
      uint64_t n = 0;
      auto end = count + std::char_traits<char>::length(count);
      auto parsed = std::from_chars(count, end, n);
      if (parsed.ec != std::errc{} || parsed.ptr != end) return {Code::kProtocolError, "invalid PostgreSQL row count"};
      *affected = n;
    }
    if (rows) {
      if (binary_rows)
        for (int j = 0; j < PQnfields(result.get()); ++j)
          if (PQftype(result.get(), j) != 17) return {Code::kProtocolError, "expected PostgreSQL bytea column"};
      SqlRows output(PQntuples(result.get()));
      for (int i = 0; i < PQntuples(result.get()); ++i) {
        auto& row = output[i];
        row.reserve(PQnfields(result.get()));
        for (int j = 0; j < PQnfields(result.get()); ++j) {
          auto& value = row.emplace_back();
          if (PQgetisnull(result.get(), i, j)) continue;
          auto* data = PQgetvalue(result.get(), i, j);
          if (binary_rows) {
            value.emplace(data, PQgetlength(result.get(), i, j));
          } else if (PQftype(result.get(), j) == 17) {
            size_t size = 0;
            std::unique_ptr<unsigned char, decltype(&PQfreemem)> bytes{
                PQunescapeBytea(reinterpret_cast<unsigned char*>(data), &size), PQfreemem};
            if (!bytes) return {Code::kOutOfMemory, "decoding PostgreSQL bytea"};
            value.emplace(reinterpret_cast<const char*>(bytes.get()), size);
          } else if (PQftype(result.get(), j) == 16) {
            value = *data == 't' ? "1" : "0";
          } else {
            value.emplace(data, PQgetlength(result.get(), i, j));
          }
        }
      }
      *rows = std::move(output);
    }
    return {};
  }
  std::shared_ptr<PgPoolState> pool_;
  PgHandle conn_{nullptr, PQfinish};
  PgIdleConnection::BatchPlans batch_plans_;
  bool wrote_batch_ = false;
  bool reserved_ = false, transaction_ = false, failed_ = false, discard_ = false;
  bool needs_reset_ = false;
};

class PgPool final : public SqlPool::Driver {
 public:
  PgPool(const MetaStoreOptions& options, PoolIsolation isolation)
      : state_(std::make_shared<PgPoolState>(options, isolation)) {}
  Result Acquire(std::unique_ptr<SqlSession>& out) override {
    if (out) return {Code::kInvalidArgument, "output already holds a SQL lease"};
    auto status = state_->options.Validate();
    if (!status.ok()) return status;
    auto session = std::make_unique<PgSession>(state_);
    status = session->Open();
    if (status.ok()) out = std::move(session);
    return status;
  }
  bool Saturated() const override {
    std::lock_guard lock(state_->mutex);
    return state_->idle.empty() && state_->slots >= state_->options.pool_size;
  }
  SqlPoolStats Stats() const override {
    constexpr auto order = std::memory_order_relaxed;
    std::lock_guard lock(state_->mutex);
    return {state_->waits.load(order),     state_->wait_us.load(order),
            state_->timeouts.load(order),  state_->serialization.load(order),
            state_->deadlocks.load(order), static_cast<unsigned>(state_->slots - state_->idle.size()),
            state_->options.pool_size,     state_->waiting,
            state_->peak_waiting};
  }

 private:
  std::shared_ptr<PgPoolState> state_;
};
std::unique_ptr<SqlPool::Driver> OpenPostgresPool(const MetaStoreOptions& options, PoolIsolation isolation) {
  return std::make_unique<PgPool>(options, isolation);
}
}  // namespace kyte::metastore
