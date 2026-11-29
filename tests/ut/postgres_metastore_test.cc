#include <libpq-fe.h>
#include <sys/socket.h>

#include <barrier>
#include <cassert>
#include <iostream>
#include <thread>

#include "kyte/metastore/sql.h"
#include "kyte/root/store.h"
#include "metaserver_fixture.h"
#include "sql_transactions.h"

namespace kytestore::tests::postgres_metastore_driver {
using namespace kyte::metastore;
using namespace meta_fixture;
static thread_local bool lose_commit_reply = false;

static void DriverContract(MetaStoreOptions config) {
  config.pool_size = 2;
  config.pool_wait = std::chrono::milliseconds(30);
  SqlPool pool(config);
  std::unique_ptr<SqlSession> a, b, extra;
  Ok(pool.Acquire(a));
  Ok(pool.Acquire(b));
  assert(pool.Acquire(extra).code == Code::kBusy);
  Ok(a->CheckAuthority());
  SqlRows rows;
  const std::string bytes("k\0\xff", 3);
  Ok(a->Query("SELECT '?'::text,?::bytea,?::bytea,?::text,?::numeric",
              {SqlBytes{bytes}, SqlBytes{""}, nullptr, UINT64_MAX}, rows));
  assert(rows.size() == 1 && rows[0][0] == "?" && rows[0][1] == bytes && rows[0][2] == "" && !rows[0][3] &&
         rows[0][4] == "18446744073709551615");
  Ok(a->QueryBytes("SELECT ?::bytea,?::bytea,NULL::bytea", {SqlBytes{bytes}, SqlBytes{""}}, rows));
  assert(rows.size() == 1 && rows[0][0] == bytes && rows[0][1] == "" && !rows[0][2]);
  assert(a->QueryBytes("SELECT 1", {}, rows).code == Code::kProtocolError);
  Ok(a->Admin("CREATE TABLE probe(id integer PRIMARY KEY,v bytea)"));
  Ok(a->Begin());
  Ok(a->Write("INSERT INTO probe VALUES(1,?)", {SqlBytes{bytes}}));
  Ok(a->Savepoint());
  Ok(a->Write("INSERT INTO probe VALUES(2,NULL)"));
  Ok(a->RollbackToSavepoint());
  Ok(a->Commit());
  Ok(b->Begin(SqlSession::Isolation::RepeatableRead));
  Ok(b->Query("SELECT id,v FROM probe ORDER BY id", {}, rows));
  assert(rows.size() == 1 && rows[0][1] == bytes);
  Ok(a->Write("INSERT INTO probe VALUES(2,NULL)"));
  Ok(b->Query("SELECT id FROM probe", {}, rows));
  assert(rows.size() == 1);
  Ok(b->Commit());
  Ok(a->Begin());
  assert(a->Write("INSERT INTO probe VALUES(2,NULL)").code == Code::kAlreadyExists);
  assert(a->Commit().code == Code::kConflict);
  Ok(a->Rollback());
  Ok(a->Query("SELECT set_config('synchronous_commit','off',false)", {}, rows));
  assert(a->CheckAuthority().code == Code::kUnavailable);
  a.reset();
  Ok(pool.Acquire(a));
  Ok(a->CheckAuthority());
  Ok(a->Query("SELECT set_config('default_transaction_read_only','on',false)", {}, rows));
  assert(a->CheckAuthority().code == Code::kUnavailable);
  a.reset();
  Ok(pool.Acquire(a));
  Ok(a->Begin());
  Ok(a->Write("INSERT INTO probe VALUES(3,NULL)"));
  Ok(a->Query("SELECT pg_backend_pid()", {}, rows));
  const auto pid = *rows.at(0).at(0);
  Ok(b->Query("SELECT pg_terminate_backend(?::int,2000)", {pid}, rows));
  assert(a->Commit().code == Code::kOutcomeUnknown);
  a.reset();
  Ok(pool.Acquire(a));
  Ok(a->Query("SELECT id FROM probe ORDER BY id", {}, rows));
  assert(rows.size() == 2 && rows.back()[0] == "2");
}
static void MembershipContract(const MetaStoreOptions& config, uint64_t scope) {
  using namespace kyte::root;
  std::unique_ptr<RootStore> first, second;
  Ok(RootStore::Open(config, scope, first));
  Ok(first->Schema(RootStore::SchemaAction::Apply));
  Ok(RootStore::Open(config, scope, second));
  Ok(second->Schema(RootStore::SchemaAction::Check));
  ChunkServerReport report{std::string(32, '1'), {"127.0.0.1", 6001}, {std::string(32, '2')}, 60, std::string(32, '3')};
  std::barrier start(2);
  RootHeartbeatReply a, b;
  std::thread peer([&] {
    start.arrive_and_wait();
    b = second->Report(report, 0);
  });
  start.arrive_and_wait();
  a = first->Report(report, 0);
  peer.join();
  Ok(a.status);
  Ok(b.status);
  assert(a.session && a.session == b.session);
  ChunkServerEndpoint route;
  uint64_t session = 0;
  Ok(second->Resolve(report.node_id, report.disk_ids[0], route, 1000000, &session));
  assert(route == report.endpoint && session == a.session);
  ++report.heartbeat_sn;
  report.accepts_new_groups = false;
  Ok(second->Report(report, session).status);
  std::vector<LiveDisk> disks;
  Ok(first->ListDisks({}, disks, 1000000));
  assert(disks.size() == 1 && !disks[0].accepts_new_groups && disks[0].session == session);
  report.node_id = std::string(32, '4');
  report.attempt_id = std::string(32, '5');
  assert(first->Report(report, 0).status.code == Code::kConflict);
}
int Entry(int, char**) {
  MetaStoreOptions config;
  Ok(MetaStoreOptions::FromEnvironment(config));
  assert(config.backend == "postgres");
  DriverContract(config);
  constexpr uint64_t ns = UINT64_MAX;
  const Call call{ns, 30000000, 197};
  SqlMetadataStore first(config, ns), second(config, ns);
  assert(!first.CheckSchema().ok());
  Ok(first.ApplySchema());
  Ok(second.CheckSchema());
  TransactionContract(first, second, call);
  IdRange ids;
  Ok(first.ReserveIds(call, IdKind::Chunk, UINT64_MAX, ids));
  assert(ids.last == UINT64_MAX);
  assert(second.ReserveIds(call, IdKind::Chunk, 1, ids).code == KYTESTORE_METADATA_LIMIT_EXCEEDED);
  // Independent MS instances may both cold-start the same allocator. Each grant owns a distinct committed range.
  IdRange left, right;
  std::barrier start(2);
  auto reserve = [&](SqlMetadataStore& db, IdRange& range) {
    start.arrive_and_wait();
    Ok(db.ReserveIds(call, IdKind::Blob, 1000000, range));
  };
  std::thread peer(reserve, std::ref(second), std::ref(right));
  reserve(first, left);
  peer.join();
  assert(std::min(left.last, right.last) == 1000000 && std::max(left.last, right.last) == 2000000);
  // Cut the reply after the actual primary commits. The first MS must withhold the grant, and the next
  // reservation must start beyond the durable high-water mark even when it comes from a different MS.
  lose_commit_reply = true;
  auto unknown = first.ReserveIds(call, IdKind::Task, 9, ids);
  assert(!lose_commit_reply && unknown.code == KYTESTORE_OUTCOME_UNKNOWN && !ids.remaining);
  Ok(second.ReserveIds(call, IdKind::Task, 3, ids));
  assert(ids.Take() == 10 && ids.last == 12);
  MembershipContract(config, ns);
  SqlPool pool(config);
  std::unique_ptr<SqlSession> session;
  Ok(pool.Acquire(session));
  Ok(session->Admin("ALTER TABLE ms_records SET UNLOGGED"));
  assert(first.CheckSchema().code == KYTESTORE_CONFLICT);
  Ok(session->Admin("ALTER TABLE ms_records SET LOGGED"));
  Ok(first.CheckSchema());
  Ok(session->Admin("ALTER TABLE ms_records DROP CONSTRAINT ms_records_record_key_check"));
  assert(first.CheckSchema().code == KYTESTORE_CONFLICT);
  return 0;
}
}  // namespace kytestore::tests::postgres_metastore_driver

extern "C" PGresult* __real_PQgetResult(PGconn*);
extern "C" PGresult* __wrap_PQgetResult(PGconn* conn) {
  using kytestore::tests::postgres_metastore_driver::lose_commit_reply;
  auto* result = __real_PQgetResult(conn);
  if (result && lose_commit_reply && PQresultStatus(result) == PGRES_COMMAND_OK &&
      std::string_view(PQcmdStatus(result)) == "COMMIT") {
    lose_commit_reply = false;
    shutdown(PQsocket(conn), SHUT_RDWR);
    PQclear(result);
    return nullptr;
  }
  return result;
}
