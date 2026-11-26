#include <algorithm>
#include <array>
#include <chrono>
#include <functional>
#include <future>
#include <iostream>
#include <stdexcept>

#include "kyte/metastore/mysql.h"
#include "kytestore/c/status.h"

namespace kytestore::experiments::blob_create {
using namespace kyte::metastore;
using Clock = std::chrono::steady_clock;

void Require(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}
void Check(const Result& result) {
  if (!result.ok()) throw std::runtime_error(result.message);
}
std::unique_ptr<MysqlSession> Connect(MysqlPool& pool) {
  std::unique_ptr<MysqlSession> session;
  Check(pool.Acquire(session));
  return session;
}
void Setup(MysqlSession& db) {
  MysqlRows settings;
  Check(db.Query("SELECT VERSION(),@@innodb_page_size,@@innodb_flush_log_at_trx_commit,@@log_bin,@@sync_binlog", {},
                 settings));
  std::cout << "version page_bytes flush_at_commit binlog sync_binlog:";
  for (const auto& field : settings.at(0)) std::cout << ' ' << field.value();
  std::cout << '\n';
  Check(
      db.Admin("CREATE TABLE probe_operations (scope BIGINT UNSIGNED, op BINARY(16), method SMALLINT UNSIGNED,"
               "digest BINARY(32), code INT, result_id BIGINT UNSIGNED, expires BIGINT UNSIGNED, "
               "PRIMARY KEY(scope,op), KEY(expires,scope,op)) ENGINE=InnoDB"));
  Check(
      db.Admin("CREATE TABLE probe_blobs (id BIGINT UNSIGNED PRIMARY KEY, capacity BIGINT UNSIGNED, policy SMALLINT,"
               "link_count INT UNSIGNED, writer_session BIGINT UNSIGNED NULL, epoch BIGINT UNSIGNED DEFAULT 0,"
               "first_valid BIGINT UNSIGNED DEFAULT 0, sealed_end BIGINT UNSIGNED DEFAULT 0, synced_end BIGINT "
               "UNSIGNED DEFAULT 0,"
               "tail BIGINT UNSIGNED NULL, next_chunk BIGINT UNSIGNED DEFAULT 0, version BIGINT UNSIGNED DEFAULT 1,"
               "KEY(writer_session,id)) ENGINE=InnoDB"));
  Check(db.Admin(
      "CREATE TABLE probe_names (name VARBINARY(255) PRIMARY KEY, id BIGINT UNSIGNED, KEY(id,name)) ENGINE=InnoDB"));
}

struct Outcome {
  kytestore_status_t code;  // Returned status of the simulated operation.
  uint64_t id;              // Object identity returned by the operation.
  bool operator==(const Outcome&) const = default;
};

// One namespace and fixed method, capacity and replica policy throughout this experiment.
Outcome Create(MysqlSession& db, uint64_t operation, uint64_t candidate, std::string_view name) {
  Check(db.Begin());
  uint64_t affected = 0;
  Check(
      db.Write("INSERT INTO probe_operations VALUES(1,UNHEX(LPAD(HEX(?),32,'0')),1,UNHEX(SHA2(?,256)),0,?,1000000) "
               "ON DUPLICATE KEY UPDATE op=probe_operations.op",
               {operation, name, candidate}, &affected));
  if (!affected) {
    MysqlRows result;
    Check(
        db.Query("SELECT code,result_id FROM probe_operations WHERE scope=1 AND op=UNHEX(LPAD(HEX(?),32,'0')) "
                 "AND method=1 AND digest=UNHEX(SHA2(?,256))",
                 {operation, name}, result));
    Check(db.Commit());
    if (result.empty()) return {KYTESTORE_CONFLICT, 0};
    const auto& row = result.at(0);
    return {std::stoi(row.at(0).value()), row.at(1) ? std::stoull(*row.at(1)) : 0};
  }
  Require(affected == 1, "unexpected operation claim count");
  Check(db.Write("INSERT INTO probe_blobs(id,capacity,policy,link_count) VALUES(?,134217728,2,1)", {candidate}));
  Check(db.Write("INSERT INTO probe_names VALUES(?,?) ON DUPLICATE KEY UPDATE id=probe_names.id", {name, candidate},
                 &affected));
  if (!affected) {
    Check(db.Write("DELETE FROM probe_blobs WHERE id=?", {candidate}));
    Check(db.Write("UPDATE probe_operations SET code=?,result_id=NULL WHERE scope=1 AND op=UNHEX(LPAD(HEX(?),32,'0'))",
                   {uint64_t(KYTESTORE_ALREADY_EXISTS), operation}));
    Check(db.Commit());
    return {KYTESTORE_ALREADY_EXISTS, 0};
  }
  Require(affected == 1, "unexpected name bind count");
  Check(db.Commit());
  return {KYTESTORE_OK, candidate};
}

std::vector<int64_t> Batch(MysqlPool& pool, uint64_t first, unsigned count) {
  auto db = Connect(pool);
  std::vector<int64_t> times;
  times.reserve(count);
  for (uint64_t id = first; id - first < count; ++id) {
    const auto name = "logs/" + std::to_string(id);
    const auto start = Clock::now();
    const auto result = Create(*db, id, id, name);
    const auto end = Clock::now();
    Require(result == Outcome{KYTESTORE_OK, id}, "unexpected create outcome");
    times.push_back(std::chrono::duration_cast<std::chrono::microseconds>(end - start).count());
  }
  return times;
}

void Run(MysqlPool& pool) {
  constexpr unsigned samples = 512;
  {
    auto db = Connect(pool);
    Setup(*db);
  }
  Batch(pool, 1, 32);
  uint64_t next = 33;
  for (unsigned round = 1; round <= 3; ++round) {
    for (unsigned clients : round % 2 ? std::array{1u, 8u} : std::array{8u, 1u}) {
      const auto start = Clock::now();
      std::vector<std::future<std::vector<int64_t>>> jobs;
      for (unsigned i = 0; i < clients; ++i) {
        jobs.emplace_back(std::async(std::launch::async, Batch, std::ref(pool), next, samples / clients));
        next += samples / clients;
      }
      std::vector<int64_t> times;
      for (auto& job : jobs) {
        auto batch = job.get();
        times.insert(times.end(), batch.begin(), batch.end());
      }
      const auto elapsed = std::chrono::duration<double>(Clock::now() - start).count();
      Require(times.size() == samples, "incomplete sample");
      std::sort(times.begin(), times.end());
      std::cout << "round=" << round << " clients=" << clients << " creates/s=" << samples / elapsed
                << " p50_us=" << times[samples / 2 - 1] << " p99_us=" << times[(samples * 99 + 99) / 100 - 1] << '\n';
    }
  }

  auto db = Connect(pool);
  MysqlRows counts;
  Check(db->Query(
      "SELECT (SELECT COUNT(*) FROM probe_blobs),(SELECT COUNT(*) FROM probe_names),"
      "(SELECT COUNT(*) FROM probe_operations),COUNT(*) FROM probe_operations o JOIN probe_blobs b ON b.id=o.result_id "
      "JOIN probe_names n ON n.id=b.id WHERE o.code=0 AND b.link_count=1 AND b.tail IS NULL AND b.sealed_end=0",
      {}, counts));
  Require(counts == MysqlRows{std::vector<std::optional<std::string>>(4, std::to_string(next - 1))},
          "object, name and outcome counts differ");

  Check(db->Begin());
  Check(db->Write("UPDATE probe_names SET name='moved/1' WHERE name='logs/1'"));
  Check(db->Write("UPDATE probe_names SET name='logs/1' WHERE name='logs/2'"));
  Check(db->Commit());
  Require(Create(*db, 1, next, "logs/1") == Outcome{KYTESTORE_OK, 1}, "lost original ID after name reuse");
  Require(Create(*db, 1, next, "different") == Outcome{KYTESTORE_CONFLICT, 0}, "accepted new arguments on replay");
  Require(Create(*db, next, next, "logs/1") == Outcome{KYTESTORE_ALREADY_EXISTS, 0}, "accepted occupied name");
  Check(db->Write("UPDATE probe_names SET name='moved/2' WHERE name='logs/1'"));
  Require(Create(*db, next, next + 1, "logs/1") == Outcome{KYTESTORE_ALREADY_EXISTS, 0}, "lost original name conflict");
  Check(db->Query("SELECT COUNT(*) FROM probe_blobs WHERE id>=?", {next}, counts));
  Require(counts == MysqlRows{{"0"}}, "name collision left an orphan object");
  // Independent sessions model two MS processes racing on the same unique indexes.
  auto contender = [&](uint64_t operation, uint64_t candidate, std::string_view name) {
    auto peer = Connect(pool);
    return Create(*peer, operation, candidate, name);
  };
  const std::string_view binary_name = "logs/\xff\t ";
  auto first = std::async(std::launch::async, contender, next + 2, next + 2, binary_name);
  auto second = std::async(std::launch::async, contender, next + 3, next + 3, binary_name);
  const auto a = first.get(), b = second.get();
  Require((a == Outcome{KYTESTORE_OK, next + 2} && b == Outcome{KYTESTORE_ALREADY_EXISTS, 0}) ||
              (b == Outcome{KYTESTORE_OK, next + 3} && a == Outcome{KYTESTORE_ALREADY_EXISTS, 0}),
          "two name claimants won");
  Check(db->Query("SELECT HEX(name) FROM probe_names WHERE name=?", {binary_name}, counts));
  Require(counts == MysqlRows{{"6C6F67732FFF0920"}}, "binary name changed in storage");
  first = std::async(std::launch::async, contender, next + 4, next + 4, "replayed");
  second = std::async(std::launch::async, contender, next + 4, next + 5, "replayed");
  const auto original = first.get();
  Require(original == second.get() && original.code == KYTESTORE_OK, "same operation returned two decisions");
  Check(db->Query("SELECT COUNT(*) FROM probe_blobs WHERE id>=?", {next}, counts));
  Require(counts == MysqlRows{{"2"}}, "contending creates left an orphan object");
  std::cout << "verified " << next - 1
            << " empty Blobs, name/operation contention, binary names and replay after rebinding\n";
}
}  // namespace kytestore::experiments::blob_create

int main() {
  using namespace kytestore::experiments::blob_create;
  try {
    MetaStoreOptions options;
    Check(MetaStoreOptions::FromEnvironment(options));
    options.pool_size = 8;
    MysqlPool pool(options);
    Run(pool);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
