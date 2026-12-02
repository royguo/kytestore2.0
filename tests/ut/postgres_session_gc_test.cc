#include <barrier>
#include <future>

#include "../../src/metaserver/sql/row_codec.h"
#include "kyte/meta/metadata_gc.h"
#include "metaserver_fixture.h"
#include "postgres_test_hooks.h"
#include "sql_transactions.h"

namespace kytestore::tests::postgres_metastore_driver {
using namespace kyte::metastore;
using namespace meta_fixture;

static void SessionDecisionReplay(const MetaStoreOptions& config) {
  constexpr uint64_t scope = 7513;
  SqlMetadataStore store(config, scope), peer(config, scope);
  Fixture f(store, peer, scope);
  SessionLease first, second;
  const auto create = f.Mut();
  std::barrier start(2);
  auto other = std::async(std::launch::async, [&] {
    start.arrive_and_wait();
    return RetrySerialization([&] { return f.b->CreateSession(create, "same", second); });
  });
  start.arrive_and_wait();
  Ok(RetrySerialization([&] { return f.a->CreateSession(create, "same", first); }));
  Ok(other.get());
  assert(first.session_id && first.session_id == second.session_id);
  assert(f.a->CreateSession(create, "different", second).code == KYTESTORE_CONFLICT);
  Ok(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(tx.Keys({Table::Session}, {Table::Session, UINT64_MAX}, 2).size() == 1);
    return {};
  }));
  const auto close = f.Mut();
  lose_commit_reply = true;
  assert(f.a->CloseSession(close, first.session_id).code == KYTESTORE_OUTCOME_UNKNOWN && !lose_commit_reply);
  Ok(f.b->CloseSession(close, first.session_id));
  assert(f.a->CloseSession(close, first.session_id + 1).code == KYTESTORE_CONFLICT);
  const auto missing = f.Mut();
  assert(f.a->CloseSession(missing, first.session_id + 1).code == KYTESTORE_NOT_FOUND);
  assert(f.b->CloseSession(missing, first.session_id + 1).code == KYTESTORE_NOT_FOUND);
}

static void FirstCollectorLease(const MetaStoreOptions& config) {
  constexpr uint64_t scope = 7512;
  const Call call{scope, 5'000'000};
  SqlMetadataStore store(config, scope);
  MetadataGc collector(store);
  SqlPool pool(config);
  std::unique_ptr<SqlSession> db;
  SqlRows rows;
  Ok(pool.Acquire(db));
  Ok(db->Begin());
  Ok(db->Query("SELECT pg_backend_pid()", {}, rows));
  const auto blocker = std::stoull(*rows.front().front());
  const auto key = kyte::meta::sql::RowCodec::Key({Table::GcState});
  const auto body = kyte::meta::sql::RowCodec::Encode(scope, key, GcStateRecord{"first", 1, UINT64_MAX});
  Ok(db->Write("INSERT INTO ms_records(namespace_id,record_key,body) VALUES(?,?,?)",
               {scope, SqlBytes{key}, SqlBytes{body}}));
  auto contender = std::async(std::launch::async, [&] {
    GcRound round;
    auto status = collector.Run(call, "second", round);
    assert(!round.examined);
    return status;
  });
  assert(WaitForBlockedBackend(*db, blocker));
  Ok(db->Commit());
  Ok(contender.get());
  Ok(store.Run(call, false, [&](Transaction& tx) -> Status {
    const auto& lease = tx.Required<GcStateRecord>({Table::GcState});
    assert(lease.worker == "first" && lease.generation == 1 && lease.expires_us == UINT64_MAX);
    return {};
  }));
}

static void ClosedSessionBatch(const MetaStoreOptions& config) {
  constexpr uint64_t scope = 7511, due = 100, first = UINT64_MAX - 1000;
  const Call call{scope, 5'000'000};
  SqlMetadataStore store(config, scope), peer(config, scope);
  MetadataGc gc(store), other(peer);
  const auto key = [](uint64_t id) { return MetadataGc::DueKey(Table::Session, id, due); };
  Ok(store.RunWriterPublication(call, [&](Transaction& tx) -> Status {
    tx.Put({Table::GcState}, GcStateRecord{"primary", 1, UINT64_MAX});
    for (size_t i = 0; i <= MetadataGc::kSessionBatch; ++i) {
      const auto id = first + i;
      tx.Put({Table::Session, id}, SessionRecord{due, i, false});
      tx.Put({Table::SessionExpiry, due, id}, uint64_t{0});
      const auto session = tx.Required<SessionRecord>({Table::Session, id});
      unsigned sends = 0;
      command_count = &sends;
      assert(tx.CloseIdleSession(id, session));
      command_count = nullptr;
      assert(sends == 1);
    }
    return {};
  }));
  // A rollback after both DELETEs must restore both tables. No task may be acknowledged on this path.
  const auto aborted = store.RunGcPage(call, [&](Transaction& tx) -> Status {
    auto page = tx.Range({Table::GcDue}, key(UINT64_MAX), 4);
    assert(tx.CollectIdleSessions(page) == 4 && page.empty());
    return {KYTESTORE_UNAVAILABLE, "collector shutdown before commit"};
  });
  assert(aborted.code == KYTESTORE_UNAVAILABLE);
  Ok(peer.Run(call, false, [&](Transaction& tx) -> Status {
    const auto session = tx.Required<SessionRecord>({Table::Session, first});
    assert(session.closed && session.expires == due && !session.renew_sn && tx.Find(key(first)));
    assert(!tx.Find({Table::SessionExpiry, due, first}));
    assert(tx.Required<uint64_t>(key(first + 1)) == 1);
    return {};
  }));
  // Hold one Session on a different connection. The batch still retires its peers, including unsigned IDs.
  SqlPool pool(config);
  std::unique_ptr<SqlSession> db;
  SqlRows rows;
  Ok(pool.Acquire(db));
  Ok(db->Begin());
  const auto locked = kyte::meta::sql::RowCodec::Key({Table::Session, first});
  Ok(db->Query("SELECT 1 FROM ms_records WHERE namespace_id=? AND record_key=? FOR UPDATE", {scope, SqlBytes{locked}},
               rows));
  assert(rows.size() == 1);
  GcRound round;
  Ok(gc.Run(call, "primary", round));
  assert(round.collected == MetadataGc::kSessionBatch - 1 && round.contended == 1 && round.busy);
  Ok(other.Run(call, "peer", round));
  assert(!round.examined);
  Ok(db->Rollback());
  unsigned sends = 0, begins = 0;
  begin_count = &begins;
  command_count = &sends;
  Ok(gc.Run(call, "primary", round));
  command_count = begin_count = nullptr;
  assert(round.collected == 2 && round.busy && begins == 1 && sends == 9);
  Ok(peer.Run(call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Find(key(first)) && !tx.Find({Table::Session, first}));
    assert(tx.Keys({Table::Session, first}, {Table::Session, UINT64_MAX}, 1).empty());
    return {};
  }));
  // A full page has the same transaction and send count as the two-row page.
  Ok(store.Run(call, true, [&](Transaction& tx) -> Status {
    for (size_t i = 0; i < MetadataGc::kSessionBatch; ++i) {
      tx.Put({Table::Session, first + i}, SessionRecord{due, 7, true});
      tx.Put(key(first + i), uint64_t{7});
    }
    return {};
  }));
  unsigned full_sends = 0, full_begins = 0;
  begin_count = &full_begins;
  command_count = &full_sends;
  Ok(gc.Run(call, "primary", round));
  begin_count = command_count = nullptr;
  assert(round.collected == MetadataGc::kSessionBatch && full_begins == 1 && full_sends == sends);
  // A lost COMMIT response cannot acknowledge removals. A second round observes the durable result.
  Ok(store.Run(call, true, [&](Transaction& tx) -> Status {
    tx.Put({Table::Session, first}, SessionRecord{due, 7, true});
    tx.Put(key(first), uint64_t{7});
    return {};
  }));
  lose_commit_reply = true;
  assert(gc.Run(call, "primary", round).code == KYTESTORE_OUTCOME_UNKNOWN && !lose_commit_reply && !round.collected);
  Ok(gc.Run(call, "primary", round));
  assert(!round.examined);
  // A database trigger suppressing one of the paired deletes must roll the other delete back too.
  Ok(store.Run(call, true, [&](Transaction& tx) -> Status {
    tx.Put({Table::Session, first}, SessionRecord{due, 7, true});
    tx.Put(key(first), uint64_t{7});
    return {};
  }));
  Ok(db->Admin("CREATE FUNCTION skip_gc_erasure() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$"));
  Ok(
      db->Admin("CREATE TRIGGER skip_gc_erasure BEFORE DELETE ON ms_task_gc FOR EACH ROW "
                "WHEN (OLD.namespace_id=7511) EXECUTE FUNCTION skip_gc_erasure()"));
  assert(gc.Run(call, "primary", round).code == KYTESTORE_CORRUPTION && !round.collected);
  Ok(peer.Run(call, false, [&](Transaction& tx) -> Status {
    assert(tx.Find(key(first)) && tx.Find({Table::Session, first}));
    return {};
  }));
  Ok(db->Admin("ALTER TABLE ms_task_gc DISABLE TRIGGER skip_gc_erasure"));
  // The fast path compares the complete CRC-bound body. A malformed Session is reported by the ordinary decoder.
  Ok(db->Write("UPDATE ms_records SET body=set_byte(body,0,get_byte(body,0)#1) WHERE namespace_id=? AND record_key=?",
               {scope, SqlBytes{locked}}));
  assert(gc.Run(call, "primary", round).code == KYTESTORE_CORRUPTION && !round.collected);
  Ok(peer.Run(call, false, [&](Transaction& tx) -> Status {
    assert(tx.Find(key(first)));
    return {};
  }));
}

void SessionGcContract(const MetaStoreOptions& config) {
  SessionDecisionReplay(config);
  FirstCollectorLease(config);
  ClosedSessionBatch(config);
}
}  // namespace kytestore::tests::postgres_metastore_driver
