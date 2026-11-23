#include "kyte/metastore/mysql.h"
#include <mysql.h>
#include <errmsg.h>
#include <mysqld_error.h>
#include <array>
#include <condition_variable>
#ifdef KYTE_BUNDLED_MYSQL_AUTH
#include <dlfcn.h>
#include <filesystem>
#endif
#include <mutex>

namespace kyte::metastore {
class MysqlDriver {
 public:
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
    Code code = Code::kIoError;
    if (Disconnected(error)) code = Code::kUnavailable;
    else if (error == ER_LOCK_DEADLOCK || error == ER_LOCK_WAIT_TIMEOUT) code = Code::kBusy;
    else if (error == ER_DUP_ENTRY) code = Code::kAlreadyExists;
    else if (error == ER_NO_SUCH_TABLE) code = Code::kNotFound;
    else if (error == ER_ACCESS_DENIED_ERROR || error == ER_BAD_DB_ERROR) code = Code::kInvalidArgument;
    Result result{code, "MySQL " + std::to_string(error) + ": " + message};
    return uncertain && (Disconnected(error) || code == Code::kIoError)
        ? kytestore::client::UnknownMutation(std::move(result)) : result;
  }
 private:
  struct Thread {
    bool ready = mysql_thread_init() == 0;
    ~Thread() { if (ready) mysql_thread_end(); }
  };
};

using MysqlHandle = std::unique_ptr<MYSQL, decltype(&mysql_close)>;
struct MysqlPoolState {
  explicit MysqlPoolState(MetaStoreOptions config) : options(std::move(config)) {}
  MetaStoreOptions options;
  std::mutex mutex;
  std::condition_variable available;
  std::vector<MysqlHandle> idle;
  unsigned open = 0;
  bool closed = false;
};

struct MysqlSession::Impl {
  explicit Impl(std::shared_ptr<MysqlPoolState> pool) : pool(std::move(pool)) {}
  std::shared_ptr<MysqlPoolState> pool;
  MysqlHandle handle{nullptr, mysql_close};
  bool transaction = false, failed = false, discard = false;
  Result Error(unsigned error, const char* message, bool uncertain = false) {
    if (MysqlDriver::Disconnected(error)) discard = true;
    if (transaction) failed = true;
    auto result = MysqlDriver::Error(error, message, uncertain);
    if (result.code == Code::kOutcomeUnknown) discard = true;
    return result;
  }
  Result Control(const char* sql, bool committing = false) {
    if (mysql_query(handle.get(), sql))
      return Error(mysql_errno(handle.get()), mysql_error(handle.get()), committing);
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
                            config.database.c_str(), config.port, nullptr, 0))
      return Error(mysql_errno(conn), mysql_error(conn));
    if (!config.tls_ca.empty() && !mysql_get_ssl_cipher(conn))
      return {Code::kUnavailable, "MySQL TLS verification required"};
    return {};
  }
};

MysqlPool::MysqlPool(MetaStoreOptions options) : state_(std::make_shared<MysqlPoolState>(std::move(options))) {}
MysqlPool::~MysqlPool() {
  std::lock_guard lock(state_->mutex);
  state_->closed = true;
  state_->available.notify_all();
}
Result MysqlPool::Acquire(std::unique_ptr<MysqlSession>& out) {
  if (out) return {Code::kInvalidArgument, "output already holds a MySQL lease"};
  auto state = state_;
  auto valid = state->options.Validate();
  if (!valid.ok()) return valid;
  if (!MysqlDriver::Ready()) return {Code::kUnavailable, "initializing MySQL client"};
  auto lease = std::unique_ptr<MysqlSession>(new MysqlSession(std::make_unique<MysqlSession::Impl>(state)));
  auto& impl = *lease->impl_;
  {
    std::unique_lock lock(state->mutex);
    if (!state->available.wait_for(lock, state->options.pool_wait, [&] {
          return state->closed || !state->idle.empty() || state->open < state->options.pool_size;
        })) return {Code::kBusy, "MySQL connection pool wait expired"};
    if (state->closed) return {Code::kUnavailable, "MySQL pool closed"};
    if (!state->idle.empty()) {
      impl.handle = std::move(state->idle.back());
      state->idle.pop_back();
    } else {
      ++state->open;
    }
  }
  if (!impl.handle) {
    auto result = impl.Connect();
    if (!result.ok()) {
      impl.handle.reset();
      std::lock_guard lock(state->mutex);
      --state->open;
      state->available.notify_one();
      return result;
    }
  }
  out = std::move(lease);
  return {};
}
MysqlSession::MysqlSession(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
MysqlSession::~MysqlSession() {
  if (!impl_->handle) return;
  if (impl_->transaction && !impl_->discard && !Rollback().ok()) impl_->discard = true;
  auto& state = *impl_->pool;
  std::lock_guard lock(state.mutex);
  if (impl_->discard || state.closed) --state.open;
  else {
    try { state.idle.push_back(std::move(impl_->handle)); }
    catch (const std::bad_alloc&) { --state.open; }
  }
  state.available.notify_one();
}
void MysqlSession::Discard() noexcept { impl_->discard = true; }
Result MysqlSession::Begin() {
  if (impl_->transaction || impl_->discard) return {Code::kConflict, "MySQL session cannot begin a transaction"};
  auto result = impl_->Control("START TRANSACTION");
  impl_->transaction = result.ok();
  return result;
}
Result MysqlSession::Commit() {
  if (!impl_->transaction || impl_->failed || impl_->discard) return {Code::kConflict, "MySQL transaction cannot commit"};
  auto result = impl_->Control("COMMIT", true);
  if (result.ok()) impl_->transaction = false;
  return result;
}
Result MysqlSession::Rollback() {
  if (!impl_->transaction) return {Code::kConflict, "no active MySQL transaction"};
  if (impl_->discard) return {Code::kUnavailable, "MySQL connection lost"};
  auto result = impl_->Control("ROLLBACK");
  if (result.ok()) impl_->transaction = impl_->failed = false;
  else impl_->discard = true;
  return result;
}
Result MysqlSession::Query(std::string_view sql, MysqlParams params, MysqlRows& rows) {
  MysqlRows result;
  auto status = Execute(sql, params, &result, nullptr);
  if (status.ok()) rows = std::move(result);
  else if (impl_->transaction) impl_->failed = true;
  return status;
}
Result MysqlSession::Write(std::string_view sql, MysqlParams params, uint64_t* affected) {
  auto status = Execute(sql, params, nullptr, affected);
  if (!status.ok() && impl_->transaction) impl_->failed = true;
  return status;
}
Result MysqlSession::Execute(std::string_view sql, MysqlParams params, MysqlRows* output, uint64_t* affected) {
  if (impl_->discard || impl_->failed) return {Code::kUnavailable, "MySQL session requires rollback or replacement"};
  auto* conn = impl_->handle.get();
  std::unique_ptr<MYSQL_STMT, decltype(&mysql_stmt_close)> stmt(mysql_stmt_init(conn), mysql_stmt_close);
  if (!stmt) return impl_->Error(mysql_errno(conn), mysql_error(conn));
  auto* s = stmt.get();
  const auto error = [&](bool uncertain = false) { return impl_->Error(mysql_stmt_errno(s), mysql_stmt_error(s), uncertain); };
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
    } else b.buffer_type = MYSQL_TYPE_NULL;
  }
  if (!input.empty() && mysql_stmt_bind_param(s, input.data())) return error();
  if ((mysql_stmt_field_count(s) != 0) != (output != nullptr))
    return {Code::kInvalidArgument, "MySQL operation and result shape disagree"};
  if (mysql_stmt_execute(s)) return error(!output && !impl_->transaction);
  if (!output) {
    if (affected) *affected = mysql_stmt_affected_rows(s);
    return {};
  }
  struct Field { std::array<char,128> bytes; unsigned long length = 0; my_bool null = 0; };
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
      if (field.length <= field.bytes.size()) row[i].emplace(field.bytes.data(), field.length);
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
