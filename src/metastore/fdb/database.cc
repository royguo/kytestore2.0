#include "metastore/fdb/database.h"

#include <algorithm>
#include <limits>

#include "common/log.h"
#include "common/system_util.h"

namespace kyte::metastore::fdb {
static const uint8_t* Bytes(std::string_view v) { return reinterpret_cast<const uint8_t*>(v.data()); }
Result Database::Error(fdb_error_t e, TransactionPhase phase) {
  if (!e) return {};
  const char* text = fdb_get_error(e);
  if (e == 2101 || e == 2102 || e == 2103) return {Code::kMetadataLimitExceeded, text};
  if (fdb_error_predicate(FDB_ERROR_PREDICATE_MAYBE_COMMITTED, e)) return {Code::kOutcomeUnknown, text};
  if (e == 1020) {
    Result r{Code::kBusy, text};
    r.cause = Code::kConflict;
    return r;
  }
  // A client timeout or cancellation can abandon an already submitted commit that later succeeds.
  // Preserve its operation identity so a retry cannot execute the mutation twice.
  const bool timeout = e == 1031 || e == 1004;
  if (phase == TransactionPhase::kCommitSubmitted && (timeout || e == 1025 || e == 1101))
    return {Code::kOutcomeUnknown, text};
  if (timeout) return {Code::kDeadlineExceeded, text};
  if (fdb_error_predicate(FDB_ERROR_PREDICATE_RETRYABLE_NOT_COMMITTED, e)) return {Code::kBusy, text};
  return {Code::kUnavailable, text};
}
void Database::Check(fdb_error_t e, TransactionPhase phase) {
  if (e) throw Failure{Error(e, phase)};
}
void Database::Ready(FDBFuture* f, TransactionPhase phase) {
  Check(fdb_future_block_until_ready(f), phase);
  Check(fdb_future_get_error(f), phase);
}
class Network {
 public:
  Network() {
    Database::Check(fdb_select_api_version(FDB_API_VERSION));
    Database::Check(fdb_setup_network());
    thread_ = std::thread([] {
      if (auto e = fdb_run_network()) LOG(ERROR, "FDB network stopped error=%s", fdb_get_error(e));
    });
  }
  ~Network() {
    if (auto e = fdb_stop_network()) LOG(ERROR, "FDB network stop error=%s", fdb_get_error(e));
    thread_.join();
  }

 private:
  std::thread thread_;
};
void Database::StartNetwork() { static Network network; }
std::string Database::Number(uint64_t n) {
  std::string out(8, '\0');
  for (size_t i = 8; i; --i, n >>= 8) out[i - 1] = static_cast<char>(n);
  return out;
}
uint64_t Database::DecodeNumber(std::string_view bytes) {
  if (bytes.size() != 8) throw Failure{{Code::kCorruption, "invalid FDB catalog integer"}};
  uint64_t n = 0;
  for (unsigned char c : bytes) n = (n << 8) | c;
  return n;
}
std::string Database::Scope(uint64_t id) { return "kytestore/v1/" + Number(id); }
std::string Database::End(std::string p) {
  while (!p.empty() && static_cast<unsigned char>(p.back()) == 255) p.pop_back();
  if (p.empty()) throw Failure{{Code::kInvalidArgument, "invalid FDB prefix"}};
  p.back() = static_cast<char>(static_cast<unsigned char>(p.back()) + 1);
  return p;
}
Database::Database(const std::string& file, std::string scope, std::string_view role, std::string_view schema_version,
                   unsigned timeout)
    : prefix_(scope + "/" + std::string(role) + "/"),
      marker_(prefix_ + "schema"),
      schema_version_(schema_version),
      clock_(scope + "/clock"),
      timeout_us_(uint64_t(timeout) * 1000000) {
  StartNetwork();
  Check(fdb_create_database(file.c_str(), &db_));
}
Database::~Database() {
  {
    std::lock_guard lock(mutex_);
    stop_ = true;
  }
  wake_.notify_all();
  if (ticker_.joinable()) ticker_.join();
  fdb_database_destroy(db_);
}
Database::Transaction Database::Begin(uint64_t budget_us) const {
  FDBTransaction* handle;
  if (!budget_us) throw Failure{{Code::kDeadlineExceeded, "FDB transaction budget expired"}};
  Check(fdb_database_create_transaction(db_, &handle));
  Transaction tx(handle, fdb_transaction_destroy);
  int64_t ms = static_cast<int64_t>((std::min(budget_us, timeout_us_) + 999) / 1000);
  Check(fdb_transaction_set_option(handle, FDB_TR_OPTION_TIMEOUT, reinterpret_cast<const uint8_t*>(&ms), sizeof(ms)));
  return tx;
}
Database::Future Database::Read(FDBTransaction* t, std::string_view key, bool snapshot) {
  return {fdb_transaction_get(t, Bytes(key), key.size(), snapshot), fdb_future_destroy};
}
std::optional<std::string> Database::Value(Future& f) {
  Ready(f.get());
  fdb_bool_t present;
  const uint8_t* data;
  int size;
  Check(fdb_future_get_value(f.get(), &present, &data, &size));
  if (!present) return {};
  return std::string(reinterpret_cast<const char*>(data), size);
}
std::optional<std::string> Database::Get(FDBTransaction* t, std::string_view key, bool snapshot) {
  auto f = Read(t, key, snapshot);
  return Value(f);
}
Database::Rows Database::Range(FDBTransaction* t, std::string lower, std::string_view end, size_t limit) {
  Rows out;
  for (int iteration = 1; out.size() < limit; ++iteration) {
    Future f(fdb_transaction_get_range(t, FDB_KEYSEL_FIRST_GREATER_OR_EQUAL(Bytes(lower), lower.size()),
                                       FDB_KEYSEL_FIRST_GREATER_OR_EQUAL(Bytes(end), end.size()),
                                       std::min<size_t>(INT_MAX, limit - out.size()), 0, FDB_STREAMING_MODE_ITERATOR,
                                       iteration, false, false),
             fdb_future_destroy);
    Ready(f.get());
    const FDBKeyValue* rows;
    int n;
    fdb_bool_t more;
    Check(fdb_future_get_keyvalue_array(f.get(), &rows, &n, &more));
    for (int i = 0; i < n; ++i)
      out.emplace_back(std::string(reinterpret_cast<const char*>(rows[i].key), rows[i].key_length),
                       std::string(reinterpret_cast<const char*>(rows[i].value), rows[i].value_length));
    if (!more) break;
    if (!n) throw Failure{{Code::kCorruption, "empty FDB range continuation"}};
    lower = out.back().first + char(0);
  }
  return out;
}
void Database::Set(FDBTransaction* t, std::string_view k, std::string_view v) {
  fdb_transaction_set(t, Bytes(k), k.size(), Bytes(v), v.size());
}
void Database::Erase(FDBTransaction* t, std::string_view k) { fdb_transaction_clear(t, Bytes(k), k.size()); }
void Database::Commit(FDBTransaction* t) {
  Future f(fdb_transaction_commit(t), fdb_future_destroy);
  Ready(f.get(), TransactionPhase::kCommitSubmitted);
}
Database::Future Database::Verify(FDBTransaction* t) const { return Read(t, marker_); }
void Database::CheckSchema(Future& f) const {
  if (Value(f) != schema_version_) throw Failure{{Code::kConflict, "missing or incompatible FDB component schema"}};
}
Result Database::Schema(bool apply) try {
  auto tx = Begin(timeout_us_);
  auto marker = Verify(tx.get());
  auto value = Value(marker);
  if (value && *value != schema_version_) return {Code::kConflict, "unsupported FDB component schema version"};
  if (!value && !apply) return {Code::kConflict, "FDB component schema has not been applied"};
  if (!value && !Range(tx.get(), prefix_, End(prefix_), 1).empty())
    return {Code::kCorruption, "unversioned nonempty FDB component"};
  auto clock = Get(tx.get(), clock_, true);
  if (!clock && !value && apply) {
    // Read the missing clock transactionally so two first-time roles cannot reset each other's clock.
    if (!Get(tx.get(), clock_)) Set(tx.get(), clock_, Number(kytestore::SystemUtil::UnixMicros()));
  } else if (!clock || !DecodeNumber(*clock))
    return {Code::kCorruption, "invalid FDB lease clock"};
  if (!value) {
    Set(tx.get(), marker_, schema_version_);
    Commit(tx.get());
  }
  std::lock_guard lock(mutex_);
  if (!ticker_.joinable()) ticker_ = std::thread(&Database::Tick, this);
  return {};
} catch (const Failure& e) {
  return e.status;
}
uint64_t Database::Now(FDBTransaction* t) const {
  auto clock = ReadClock(t, true);
  return ClockValue(clock);
}
void Database::Protect(FDBTransaction* t, std::string_view key) {
  std::string end(key);
  end.push_back(0);
  Check(fdb_transaction_add_conflict_range(t, Bytes(key), key.size(), Bytes(end), end.size(),
                                           FDB_CONFLICT_RANGE_TYPE_READ));
}

uint64_t Database::ClockValue(Future& clock) {
  auto value = Value(clock);
  if (!value) throw Failure{{Code::kCorruption, "missing FDB lease clock"}};
  auto now = DecodeNumber(*value);
  if (!now) throw Failure{{Code::kCorruption, "zero FDB lease clock"}};
  return now;
}
uint64_t Database::AdvanceClock(uint64_t estimate, uint64_t committed, std::chrono::microseconds elapsed) {
  if (!estimate) return committed;
  // A paused publisher can contribute at most one bounded step when it resumes.
  const auto step = static_cast<uint64_t>(std::clamp<int64_t>(elapsed.count(), 0, 250000));
  return std::max(committed, estimate + std::min(step, UINT64_MAX - estimate));
}
void Database::Tick() {
  using Clock = std::chrono::steady_clock;
  constexpr auto interval = std::chrono::milliseconds(100);
  uint64_t estimate = 0;
  auto sampled = Clock::now();
  std::unique_lock lock(mutex_);
  while (!wake_.wait_for(lock, interval, [&] { return stop_; })) {
    lock.unlock();
    try {
      auto tx = Begin(500000);
      auto value = Get(tx.get(), clock_);
      if (!value) throw Failure{{Code::kCorruption, "missing FDB lease clock"}};
      const auto committed = DecodeNumber(*value);
      if (!committed) throw Failure{{Code::kCorruption, "zero FDB lease clock"}};
      const auto now = Clock::now();
      estimate =
          AdvanceClock(estimate, committed, std::chrono::duration_cast<std::chrono::microseconds>(now - sampled));
      sampled = now;
      // Preserve elapsed time across another publisher's successful tick or a definite conflict.
      // Only a full interval of new time merits a write. All publishers fence the same committed key.
      if (estimate - committed >= std::chrono::duration_cast<std::chrono::microseconds>(interval).count()) {
        Set(tx.get(), clock_, Number(estimate));
        Commit(tx.get());
      }
    } catch (const Failure& e) {
      if (e.status.cause != Code::kConflict) {
        estimate = 0;
        LOG_EVERY_N_SECONDS(WARNING, 30, "FDB lease clock update code=%u detail=%s", unsigned(e.status.code),
                            e.status.message.c_str());
      }
    }
    lock.lock();
  }
}
}  // namespace kyte::metastore::fdb
