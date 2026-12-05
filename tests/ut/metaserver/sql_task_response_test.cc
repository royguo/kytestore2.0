#include <cassert>

#include "metaserver/metadata_gc.h"
#include "metaserver/sql/catalog_tasks.h"
#include "metaserver/sql/physical_tasks.h"
#include "ut/common/scripted_sql.h"

namespace kytestore::tests::sql_task_response {
using namespace kyte::meta;
using namespace kyte::metastore;
using scripted_sql::Session;
using sql::CatalogTasks;
using sql::PhysicalTasks;
static void Failure(auto action, kytestore_status_t code = KYTESTORE_CORRUPTION) {
  try {
    action();
  } catch (const StoreFailure& e) {
    assert(e.status.code == code);
    return;
  }
  assert(false);
}
static void Catalog() {
  Session db;
  StorePage batch;
  uint64_t n = 0;
  for (StoreKey key :
       {StoreKey{Table::SessionExpiry, 9, 4}, StoreKey{Table::Reclaim, 4}, StoreKey{Table::Detached, 4, 8},
        StoreKey{Table::GcDue, 9, 4, std::string(1, char(Table::Session))}}) {
    const bool gc = key.table == Table::GcDue;
    const auto progress = key.table == Table::Detached ? key.index : uint64_t(91);
    std::optional<StoreRow> result;
    db.Expect("available_at_us=? FOR UPDATE", {{std::to_string(progress)}});
    assert(CatalogTasks::Find(db, 7, key, " FOR UPDATE", result).ok() && std::get<uint64_t>(*result) == progress);
    db.Expect("available_at_us=?");
    assert(CatalogTasks::Find(db, 7, key, "", result).ok() && !result);
    for (auto rows : std::vector<SqlRows>{{{"9", "0"}}, {{std::nullopt}}, {{"-1"}}, {{"1"}, {"2"}}}) {
      db.Expect("SELECT progress", rows);
      Failure([&] { CatalogTasks::Find(db, 7, key, "", result); });
    }
    db.Expect("DO NOTHING", {}, {}, 0);
    assert(CatalogTasks::Write(db, 7, key, progress, false, n).ok() && !n);
    db.Expect(gc ? "LEAST(" : key.table == Table::Reclaim ? "GREATEST(" : "available_at_us=excluded.");
    assert(CatalogTasks::Write(db, 7, key, progress, true, n).ok() && n == 1);
    db.Expect("available_at_us=?", {}, {}, 0);
    assert(CatalogTasks::Remove(db, 7, key, n).ok() && !n);
    if (gc || key.table == Table::SessionExpiry) {
      auto later = key;
      later.owner += 50;
      db.Expect("SET available_at_us=?,progress=?", {}, {}, 0);
      assert(CatalogTasks::Reschedule(db, 7, key, later, 17, n).ok() && !n);
      ++later.index;
      Failure([&] { CatalogTasks::Reschedule(db, 7, key, later, 17, n); });
    }
    SqlRows rows{{std::to_string(key.owner), std::to_string(key.index), std::to_string(progress)}};
    if (gc) rows[0].insert(rows[0].begin() + 2, std::to_string(unsigned(Table::Session)));
    for (bool reverse : {true, false}) {
      db.Expect(reverse ? "DESC LIMIT ?" : " LIMIT ?", rows);
      StorePage page;
      assert(CatalogTasks::Range(db, 7, key, key, 1, reverse, "", page).ok() && page.size() == 1 &&
             page[0].first == key && std::get<uint64_t>(page[0].second) == progress);
    }
    batch.emplace_back(key, progress);
  }
  db.Expect("ms_task_catalog_maintenance", {}, {}, 3);
  db.Expect("ms_task_gc");
  assert(CatalogTasks::InsertNew(db, 7, batch, n).ok() && n == 4);
  const SessionRecord closed{9, 91, true};
  for (bool success : {true, false}) {
    auto count = success ? "1" : "0";
    db.Expect("INSERT INTO ms_task_gc", {{count, count}});
    assert(CatalogTasks::CloseIdleSession(db, 7, 4, closed) == success);
  }
  db.Expect("INSERT INTO ms_task_gc", {{"1", "0"}});
  Failure([&] { CatalogTasks::CloseIdleSession(db, 7, 4, closed); });
  StorePage due{batch.back()};
  db.Expect("SKIP LOCKED", {{"4"}});
  assert(CatalogTasks::CollectIdleSessions(db, 7, 9, due) == std::vector<uint64_t>{4});
  db.Expect("SKIP LOCKED", {{std::nullopt}});
  Failure([&] { CatalogTasks::CollectIdleSessions(db, 7, 9, due); });
  Failure([&] { CatalogTasks::CollectIdleSessions(db, 7, 8, due); });
  assert(CatalogTasks::Tables().size() == 2);
}
static void Physical() {
  Session db;
  PhysicalTasks::Cache cache;
  size_t bytes = 0;
  using Access = MetadataStore::Access;
  PhysicalTasks tasks(db, 7, Access::Write, cache, bytes), claims(db, 7, Access::ClaimWork, cache, bytes),
      receipts(db, 7, Access::UnitReceipts, cache, bytes);
  TaskRecord t;
  t.work.ticket = {10, 0, 5};
  t.work.blob = {7, 4};
  t.work.target.chunk.chunk_id = 8;
  t.work.target.replica.unique_id = 56;
  t.work.target.replica.unit_chunk_id = 12;
  t.work.target.replica.target = {"node", std::string(32, 'a')};
  t.work.action = SealWork{};
  t.expires = 24;
  const StoreKey work{Table::Work, 10}, ready{Table::Ready, 24, 10};
  SqlRows encoded(1);
  db.observe_write = [&](std::span<const SqlParam> args) {
    assert(std::get<uint64_t>(args[0]) == 7 && args.size() == PhysicalTasks::Schema().columns.size());
    for (const auto& arg : args.subspan(1)) {
      if (auto* text = std::get_if<std::string_view>(&arg)) {
        assert(text->starts_with('{') && text->ends_with('}'));
        auto value = text->substr(1, text->size() - 2);
        encoded[0].push_back(value == "NULL" ? std::nullopt : std::optional<std::string>(value));
      } else {
        auto values = std::get<SqlByteArray>(arg).values;
        assert(values.size() == 1);
        encoded[0].emplace_back(std::string(values[0]));
      }
    }
  };
  db.Expect("ON CONFLICT(namespace_id,task_id) DO NOTHING");
  assert(tasks.InsertIfAbsent(work, t));
  db.observe_write = {};
  assert(encoded[0].front() == "10" && encoded[0][1] == "4" && encoded[0][2] == "8" && encoded[0].back()->size() > 6);
  cache.clear();
  db.Expect("FOR UPDATE SKIP LOCKED", encoded);
  auto selected = claims.Range(ready, ready, 1, false, false, 1);
  assert(selected.size() == 1 && selected[0].first == ready && bytes == encoded[0].back()->size());
  assert(std::get<TaskRecord>(*claims.Find(work)).work.target.replica == t.work.target.replica);
  auto claimed = t;
  claimed.claim_owner = "worker";
  claimed.expires += 10;
  ++claimed.work.ticket.claim_generation;
  db.Expect("AND claim_generation=?", {}, {}, 0);
  Failure([&] { claims.WriteRows({{work, claimed}}, true); }, KYTESTORE_CONFLICT);
  assert(std::get<TaskRecord>(*claims.Find(work)).claim_owner.empty());
  db.Expect("AND claim_generation=?");
  claims.WriteRows({{work, claimed}}, true);
  assert(std::get<TaskRecord>(*claims.Find(work)).claim_owner == "worker");
  auto done = claimed;
  done.state = TaskState::Completed;
  db.Expect("available_at_us=NULL", {}, {}, 0);
  Failure([&] { receipts.WriteRows({{work, done}}, true); }, KYTESTORE_CONFLICT);
  db.Expect("available_at_us=NULL");
  receipts.WriteRows({{work, done}}, true);
  assert(std::get<TaskRecord>(*tasks.Find(work)).Completed());
  const std::array<StoreKey, 2> keys{work, StoreKey{Table::Work, 11}};
  cache.clear();
  db.Expect("ORDER BY task_id FOR UPDATE SKIP LOCKED", encoded);
  assert(tasks.Prefetch(keys, true) == std::vector<StoreKey>{keys[1]});
  assert(tasks.Find(work));
  for (size_t field : {0u, 2u, 8u, 9u, 11u, 13u, 17u, 18u, 19u}) {
    auto bad = encoded;
    if (field == 19)
      bad[0].back()->back() ^= 1;
    else if (field == 11 || field == 18)
      bad[0][field] = "-2";
    else
      bad[0][field].reset();
    cache.clear();
    db.Expect("FROM ms_task_chunk_lifecycle", bad);
    Failure([&] { tasks.Find(work); });
    assert(!cache.contains(work));
  }
  db.Expect("SELECT task_id", {{"10"}});
  assert(tasks.Range(work, work, 1, true, true).front().first == work);
  db.Expect("SELECT available_at_us,task_id", {{"24", "10"}});
  assert(tasks.Range(ready, ready, 1, true, true).front().first == ready);
  auto member = MetadataGc::MemberKey(4, 8, 10);
  db.Expect("SELECT blob_id,group_id,task_id", {{"4", "8", "10"}});
  assert(tasks.Range(member, member, 1, false, true).front().first == member);
  db.Expect("SELECT DISTINCT hits.group_id", {{"8"}, {"27"}});
  std::array<std::string_view, 1> disks{"test-disk"};
  assert((tasks.DiskGroups(disks, 7, 27, 2) == std::vector<uint64_t>{8, 27}));
  db.Expect("DELETE FROM ms_task_chunk_lifecycle");
  assert(tasks.Remove(work) && !tasks.Find(work));
  db.Expect("INSERT INTO ms_task_chunk_lifecycle", {}, {Code::kAlreadyExists, "duplicate"});
  Failure([&] { tasks.WriteRows({{work, t}}, false); });
}
int Entry(int, char**) {
  Catalog();
  Physical();
  return 0;
}
}  // namespace kytestore::tests::sql_task_response
