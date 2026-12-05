#include <cassert>

#include "metaserver/sql_store.h"
#include "ut/common/postgres_peer.h"

namespace kytestore::tests::sql_transaction_fault {
using namespace kyte::meta;
using postgres_peer::Parameters;
using postgres_peer::Reply;

enum class Fault {
  Schema,
  LosePrimary,
  EmptyClock,
  ZeroClock,
  NegativeClock,
  ExtraColumn,
  NoColumns,
  Refuse,
  LostCommit
};

static void Run(Fault fault, bool writable) {
  // Only the script thread mutates the per-transaction counters. The client changes the injection between transactions.
  std::atomic<bool> inject{true};
  std::atomic<unsigned> authorities{0}, clocks{0}, commits{0}, rollbacks{0};
  const auto version = std::to_string(SqlMetadataStore::kPostgresSchemaVersion);
  postgres_peer::Peer peer([&](std::string_view sql, const Parameters&) -> Reply {
    if (sql.starts_with("BEGIN ")) return {"BEGIN"};
    if (sql == "DISCARD ALL") return {"DISCARD ALL"};
    if (sql == "ROLLBACK") {
      ++rollbacks;
      return {"ROLLBACK"};
    }
    if (sql == "COMMIT") {
      ++commits;
      return {"COMMIT", {}, {}, inject && fault == Fault::LostCommit};
    }
    if (sql.find("kyte_schema_versions") != sql.npos) {
      assert(sql.find("FOR SHARE") != sql.npos);
      const auto check = ++authorities;
      return {"SELECT 1",
              {{inject && fault == Fault::LosePrimary && check == 2 ? "read_only" : "primary",
                inject && fault == Fault::Schema ? "0" : version}}};
    }
    assert(sql.starts_with("SELECT ") && sql.find("statement_timestamp()") != sql.npos);
    ++clocks;
    if (inject) {
      if (fault == Fault::EmptyClock) return {"SELECT 0"};
      if (fault == Fault::ZeroClock) return {"SELECT 1", {{"0"}}};
      if (fault == Fault::NegativeClock) return {"SELECT 1", {{"-1"}}};
      if (fault == Fault::ExtraColumn) return {"SELECT 1", {{"42", "7"}}};
      if (fault == Fault::NoColumns) return {"SELECT 1", {Parameters{}}};
    }
    return {"SELECT 1", {{"18446744073709551615"}}};
  });
  SqlMetadataStore store(peer.Options(), 42);
  unsigned actions = 0;
  auto action = [&](Transaction& tx) -> Status {
    ++actions;
    const auto timestamp = tx.NowMicros();
    assert(tx.NowMicros() == timestamp);
    if (inject && fault == Fault::Refuse) return {KYTESTORE_CONFLICT, "stale writer"};
    return {};
  };
  assert(store.Run({41, 2'000'000}, writable, action).code == KYTESTORE_NAMESPACE_MISMATCH);
  assert(store.Run({42, 0}, writable, action).code == KYTESTORE_DEADLINE_EXCEEDED);
  assert(actions == 0 && peer.connections == 0);
  const Call call{42, 3'000'000};
  const auto failure = store.Run(call, writable, action);
  const bool lost = fault == Fault::LostCommit;
  const auto expected = fault == Fault::Schema || fault == Fault::LosePrimary ? KYTESTORE_UNAVAILABLE
                        : fault == Fault::Refuse                              ? KYTESTORE_CONFLICT
                        : lost ? (writable ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_UNAVAILABLE)
                               : KYTESTORE_CORRUPTION;
  assert(failure.code == expected && commits == unsigned(lost));
  assert(actions == unsigned(fault != Fault::Schema) && clocks == actions);
  if (fault == Fault::Refuse) assert(rollbacks == 1);

  inject = false;
  assert(store
             .Run(call, writable,
                  [&](Transaction& tx) -> Status {
                    ++actions;
                    assert(tx.NowMicros() == UINT64_MAX && tx.NowMicros() == UINT64_MAX);
                    return {};
                  })
             .ok());
  assert(commits == 1U + lost && clocks == actions);
}
int Entry(int, char**) {
  for (auto fault : {Fault::Schema, Fault::LosePrimary, Fault::EmptyClock, Fault::ZeroClock, Fault::NegativeClock,
                     Fault::ExtraColumn, Fault::NoColumns, Fault::Refuse, Fault::LostCommit})
    Run(fault, true);
  Run(Fault::LostCommit, false);
  return 0;
}
}  // namespace kytestore::tests::sql_transaction_fault
