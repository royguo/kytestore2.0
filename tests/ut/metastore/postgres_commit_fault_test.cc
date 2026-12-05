#include "ut/common/postgres_peer.h"

namespace kytestore::tests::postgres_commit_fault {
using namespace kyte::metastore;
static void CommitDecision(std::string state, Code expected, Code cause) {
  std::atomic<unsigned> commits{0}, writes{0};
  postgres_peer::Peer peer([&](std::string_view sql, const postgres_peer::Parameters& args) -> postgres_peer::Reply {
    if (sql == "COMMIT" && ++commits == 1) return {{}, {}, state, state.empty()};
    if (sql.starts_with("UPDATE ")) {
      assert((args == postgres_peer::Parameters{"2", "1"}));
      ++writes;
      return {"UPDATE 1"};
    }
    assert(sql.starts_with("BEGIN ") || sql == "COMMIT" || sql == "ROLLBACK" || sql == "DISCARD ALL");
    return {std::string(sql.substr(0, sql.find(' ')))};
  });
  SqlPool pool(peer.Options(), PoolIsolation::Serializable);
  std::unique_ptr<SqlSession> session;
  assert(pool.Acquire(session).ok() && session->Begin().ok());
  uint64_t affected = 99;
  assert(session->Write("UPDATE item SET revision=? WHERE revision=?", {uint64_t{2}, uint64_t{1}}, &affected).ok());
  assert(affected == 1);
  const auto failure = session->Commit();
  assert(failure.code == expected && failure.cause == cause);
  assert(session->Commit().code == Code::kConflict && commits == 1 && writes == 1);
  const auto stats = pool.Stats();
  assert(stats.serialization_failures == (state == "40001") && stats.deadlocks == (state == "40P01"));
  session.reset();
  assert(!pool.Saturated() && pool.Stats().active == 0);
  assert(pool.Acquire(session).ok() && session->Begin().ok());
  if (expected == Code::kBusy) {
    // PostgreSQL confirmed rollback. The caller can replay the entire transaction on the clean lease.
    assert(session->Write("UPDATE item SET revision=? WHERE revision=?", {uint64_t{2}, uint64_t{1}}).ok());
    assert(session->Commit().ok());
    assert(writes == 2 && commits == 2 && peer.connections == 1);
  } else {
    // An unacknowledged mutation retires its connection. Checking out another lease cannot replay the write.
    assert(session->Rollback().ok());
    assert(writes == 1 && commits == 1 && peer.connections == 2);
  }
}
static void RetireDirtyLease(bool fail_rollback) {
  std::atomic<unsigned> rollbacks{0}, resets{0}, reads{0};
  postgres_peer::Peer peer([&](std::string_view sql, const postgres_peer::Parameters&) -> postgres_peer::Reply {
    if (sql.starts_with("BEGIN ")) return {"BEGIN"};
    if (sql == "ROLLBACK") {
      const bool lose_reply = ++rollbacks == 1 && fail_rollback;
      return {"ROLLBACK", {}, {}, lose_reply};
    }
    if (sql == "DISCARD ALL") {
      const bool lose_reply = ++resets == 1 && !fail_rollback;
      return {"DISCARD ALL", {}, {}, lose_reply};
    }
    assert(sql == "SELECT 17");
    ++reads;
    return {"SELECT 1", {{"17"}}};
  });
  auto options = peer.Options();
  options.pool_wait = std::chrono::milliseconds(10);
  SqlPool pool(options, SqlPool::Isolation::Serializable);
  std::unique_ptr<SqlSession> held, next;
  assert(pool.Acquire(held).ok() && held->Begin().ok());
  assert(pool.Acquire(next).code == Code::kBusy && !next && pool.Stats().timeouts == 1);
  assert(pool.Saturated() && pool.Stats().active == 1);
  held.reset();  // The lease destructor must retire the socket if either cleanup step loses its reply.
  assert(!pool.Saturated() && pool.Stats().active == 0 && rollbacks == 1 && resets == unsigned(!fail_rollback));
  assert(pool.Acquire(next).ok());
  SqlRows rows;
  assert(next->Query("SELECT 17", {}, rows).ok() && rows.size() == 1 && rows[0][0] == "17");
  assert(reads == 1 && peer.connections == 2);
}
int Entry(int, char**) {
  RetireDirtyLease(false);
  RetireDirtyLease(true);
  CommitDecision("40001", Code::kBusy, Code::kConflict);
  CommitDecision("40P01", Code::kBusy, Code::kConflict);
  CommitDecision("55P03", Code::kBusy, Code::kOk);
  CommitDecision("", Code::kOutcomeUnknown, Code::kUnavailable);
  CommitDecision("40003", Code::kOutcomeUnknown, Code::kIoError);
  return 0;
}
}  // namespace kytestore::tests::postgres_commit_fault
