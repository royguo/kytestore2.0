#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <iostream>
#include <random>
#include <thread>

#include "../ut/metaserver_fixture.h"
#include "kyte/meta/sql_store.h"
#include "kyte/metastore/mysql.h"

namespace kytestore::experiments::metadata_gc {
using namespace tests::meta_fixture;
using Clock = std::chrono::steady_clock;
static void Check(const auto& s) {
  if (!s.ok()) throw std::runtime_error(s.message);
}
// Count committed rows by their binary key tag. Only the measurement takes a whole-table snapshot.
static void Inventory(kyte::metastore::MysqlPool& pool, std::string_view phase) {
  std::unique_ptr<kyte::metastore::MysqlSession> db;
  Check(pool.Acquire(db));
  kyte::metastore::SqlRows rows;
  Check(
      db->Query("SELECT HEX(LEFT(record_key,1)),COUNT(*),SUM(OCTET_LENGTH(record_key)+OCTET_LENGTH(body)) "
                "FROM ms_records WHERE namespace_id=7 GROUP BY HEX(LEFT(record_key,1)) ORDER BY 1",
                {}, rows));
  for (const auto& row : rows) std::cout << phase << ',' << *row[0] << ',' << *row[1] << ',' << *row[2] << '\n';
}
static int Churn(const char* audit_file) {
  kyte::metastore::MetaStoreOptions options;
  Check(kyte::metastore::MetaStoreOptions::FromEnvironment(options));
  SqlMetadataStore store(options, 7);
  Check(store.ApplySchema());
  kyte::metastore::MysqlPool sql(options);
  Fixture f(store, store, 7);
  f.options.session_lease_us = 1'000'000;
  f.Restart();
  std::mt19937_64 rng(31057);
  auto mutation = [&] { return Mutation{f.call, {rng(), rng()}}; };
  for (size_t i = 0; i < 128; ++i) {
    BlobId id;
    Check(f.a->CreateBlob(mutation(), {65536, ReplicaType::Replica, "churn", {}, 3}, id));
    SessionLease session;
    Check(f.a->CreateSession(mutation(), "writer", session));
    Decision<WriteView> opened;
    Check(f.a->OpenWrite(mutation(), id, session.session_id, opened));
    auto writer = std::get<WriteView>(opened);
    const auto& group = *writer.candidate;
    WriterPosition pos{writer.owner, writer.view.state.map_version, 0};
    CommittedChunkGroup committed;
    Check(f.a->CommitChunkGroup(mutation(), {{pos, {}}, group.plan.key, {}, f.chunks.CreateUnits(group)}, committed));
    pos.map_version = committed.map_version;
    const auto proof = f.chunks.Write(committed.active, std::string(4096, 'a'));
    Decision<AdoptedEnd> end;
    Check(f.b->CloseWriter(mutation(), {pos, proof}, end));
    Check(f.b->CloseSession(mutation(), session.session_id));
    Check(f.Pump());
    Decision<std::monostate> removed;
    Check(f.b->DeleteBlob(mutation(), id, removed));
    Check(f.Pump());
    if (!f.chunks.units.empty()) throw std::runtime_error("unsettled physical work");
  }
  std::cout << "phase,family,rows,encoded_key_and_body_bytes\n";
  Inventory(sql, "before");
  const auto started = Clock::now();
  const auto sink = [&](uint64_t ns, const StoreKey& key, const AuditBatch& batch) {
    return MetadataGc::AppendAuditFile(audit_file, ns, key, batch);
  };
  for (;;) {
    if (Clock::now() - started > std::chrono::minutes(5)) throw std::runtime_error("GC backlog did not drain");
    Check(f.a->Maintain(f.call, 16));
    GcRound r;
    Check(f.b->Collector().Run(f.call, "probe", sink, r));
    if (!r.busy && !r.audited) {
      bool done = false;
      Check(store.Run(f.call, false, [&](Transaction& tx) -> Status {
        done = tx.Range({Table::Session}, {Table::Physical, UINT64_MAX}, 1).empty() &&
               tx.Range({Table::Work}, {Table::GcMember, UINT64_MAX}, 1).empty();
        return {};
      }));
      if (done) break;
    }
    // Drive explicit rounds to measure what is collectible; due-time eligibility still uses the real MySQL clock.
    std::this_thread::sleep_for(std::chrono::milliseconds(r.busy ? 5 : 100));
  }
  Inventory(sql, "after");
  return 0;
}
// Distinct names and operation IDs isolate contention in the existing Create transaction. Replay transient
// rejections with the same mutation ID. Time each success from its first attempt through its committed answer.
static int ConcurrentCreates() {
  kyte::metastore::MetaStoreOptions options;
  Check(kyte::metastore::MetaStoreOptions::FromEnvironment(options));
  options.pool_size = 16;
  SqlMetadataStore store(options, 7);
  Check(store.ApplySchema());
  kyte::metastore::MysqlPool sql(options);
  auto counters = [&] {
    std::unique_ptr<kyte::metastore::MysqlSession> db;
    Check(sql.Acquire(db));
    kyte::metastore::SqlRows rows;
    Check(db->Query(
        "SELECT (SELECT COUNT FROM information_schema.innodb_metrics WHERE NAME='lock_deadlocks'), "
        "(SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME='Innodb_row_lock_waits')",
        {}, rows));
    if (rows.size() != 1 || rows[0].size() != 2 || !rows[0][0] || !rows[0][1])
      throw std::runtime_error(
          "enable InnoDB metrics and performance_schema global status for contention measurements");
    return std::array{std::stoull(*rows[0][0]), std::stoull(*rows[0][1])};
  };
  Fixture f(store, store, 7);
  constexpr unsigned count = 256;
  std::cout
      << "run,connections,committed,calls_per_second,p50_us,p99_us,retries,innodb_deadlocks,innodb_row_lock_waits\n";
  unsigned run = 0;
  for (unsigned concurrency : {1, 8, 16, 16, 8, 1}) {
    ++run;
    std::atomic<unsigned> next = 0, retries = 0;
    std::array<double, count> us{};
    std::vector<std::thread> threads;
    std::barrier gate(concurrency + 1);
    const auto before = counters();
    for (unsigned h = 0; h < concurrency; ++h)
      threads.emplace_back([&, h] {
        std::mt19937_64 rng(14971 * run + h);
        gate.arrive_and_wait();
        for (unsigned id; (id = next.fetch_add(1)) < count;) {
          const auto t = Clock::now();
          const std::string name = "concurrent/" + std::to_string(run) + "/" + std::to_string(id);
          const Mutation m{f.call, {rng(), rng()}};
          BlobId blob;
          for (unsigned attempt = 0;; ++attempt) {
            const auto status = f.a->CreateBlob(m, {65536, ReplicaType::Replica, name, {}, 3}, blob);
            if (status.ok()) break;
            if ((status.code != KYTESTORE_BUSY && status.code != KYTESTORE_UNAVAILABLE) || attempt >= 1000)
              Check(status);
            ++retries;
            std::this_thread::sleep_for(std::chrono::microseconds(100 + rng() % 1000));
          }
          us[id] = std::chrono::duration<double, std::micro>(Clock::now() - t).count();
        }
      });
    const auto t = Clock::now();
    gate.arrive_and_wait();
    for (auto& worker : threads) worker.join();
    const auto elapsed = std::chrono::duration<double>(Clock::now() - t).count();
    const auto after = counters();
    std::ranges::sort(us);
    std::cout << run << ',' << concurrency << ',' << count << ',' << count / elapsed << ',' << us[count / 2] << ','
              << us[(99 * count - 1) / 100] << ',' << retries.load() << ',' << after[0] - before[0] << ','
              << after[1] - before[1] << '\n';
  }
  return 0;
}
// Each invocation needs a fresh private schema. Both arms create the same durable backlog and use the actual MS API.
static int Run(bool enabled, const char* audit_file) {
  kyte::metastore::MetaStoreOptions db;
  Check(kyte::metastore::MetaStoreOptions::FromEnvironment(db));
  SqlMetadataStore store(db, 7);
  Check(store.ApplySchema());
  Fixture f(store, store, 7);
  const auto sink = [audit_file](uint64_t ns, const StoreKey& key, const AuditBatch& batch) {
    return MetadataGc::AppendAuditFile(audit_file, ns, key, batch);
  };
  GcRound pass;
  for (unsigned i = 0; i < 4; ++i) Check(f.a->Collector().Run(f.call, "probe", sink, pass));
  // Old tombstones and their due keys are injected directly to isolate GC contention from physical deletion cost.
  constexpr size_t backlog = 4096, samples = 320;
  for (size_t page = 0; page < backlog; page += 64)
    Check(store.Run(f.call, true, [&](Transaction& tx) -> Status {
      for (size_t i = page; i < page + 64; ++i) {
        BlobRecord b;
        b.deleted = true;
        b.state.blob = {7, 1'000'000 + i};
        tx.Put({Table::Blob, b.state.blob.low}, b);
        MetadataGc::Schedule(tx, Table::Blob, b.state.blob.low);
      }
      return {};
    }));
  BlobId routed;
  Check(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "route", {}, 3}, routed));
  SessionLease lease;
  Check(f.a->CreateSession(f.Mut(), "probe", lease));
  Decision<WriteView> opened;
  Check(f.a->OpenWrite(f.Mut(), routed, lease.session_id, opened));
  auto writer = std::get<WriteView>(opened);
  const auto& plan = *writer.candidate;
  WriterPosition pos{writer.owner, writer.view.state.map_version, 0};
  CommittedChunkGroup committed;
  Check(f.a->CommitChunkGroup(f.Mut(), {{pos, {}}, plan.plan.key, {}, f.chunks.CreateUnits(plan)}, committed));
  pos.map_version = committed.map_version;
  const auto data = f.chunks.Write(committed.active, std::string(4096, 'x'));
  uint64_t end = 0;
  Check(f.a->CheckinChunk(f.call, pos, data, end));
  std::atomic<bool> stop{false};
  uint64_t collected = 0, audited = 0, errors = 0;
  std::thread worker([&] {
    while (enabled && !stop.load()) {
      const auto started = Clock::now();
      const auto s = f.b->Collector().Run(f.call, "probe", sink, pass);
      errors += !s.ok();
      collected += pass.collected;
      audited += pass.audited;
      std::this_thread::sleep_for(
          MetadataGc::NextDelay(std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - started)));
    }
  });
  std::array<std::vector<double>, 3> latencies;
  const auto start = Clock::now();
  for (size_t i = 0; i < samples; ++i) {
    auto time = [&](size_t k, auto fn) {
      const auto t = Clock::now();
      Check(fn());
      latencies[k].push_back(std::chrono::duration<double, std::micro>(Clock::now() - t).count());
    };
    BlobId id;
    const auto name = "probe/" + std::to_string(i);
    time(0, [&] { return f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, name, {}, 3}, id); });
    BlobReadMap map;
    time(1, [&] { return f.a->OpenRead(f.call, routed, map); });
    Decision<DurableEnd> sync;
    time(2, [&] { return f.a->SyncWriter(f.Mut(), {pos, data}, 4096, 7, sync); });
    std::this_thread::sleep_until(start + std::chrono::milliseconds(15 * (i + 1)));
  }
  const auto elapsed = std::chrono::duration<double>(Clock::now() - start).count();
  stop = true;
  worker.join();
  constexpr std::array ops{"create", "open_read", "sync"};
  for (size_t k = 0; k < ops.size(); ++k) {
    auto& us = latencies[k];
    std::ranges::sort(us);
    std::cout << (enabled ? "on" : "off") << ',' << ops[k] << ',' << samples << ',' << us[samples / 2] << ','
              << us[(99 * samples - 1) / 100] << ',' << samples * 3 / elapsed << ',' << collected << ',' << audited
              << ',' << errors << '\n';
  }
  return errors || (enabled && (!collected || !audited));
}
}  // namespace kytestore::experiments::metadata_gc
int main(int argc, char** argv) {
  if (argc == 2 && std::string_view(argv[1]) == "create-contention")
    return kytestore::experiments::metadata_gc::ConcurrentCreates();
  if (argc == 3 && std::string_view(argv[1]) == "churn") return kytestore::experiments::metadata_gc::Churn(argv[2]);
  if (argc != 3 || (std::string_view(argv[1]) != "on" && std::string_view(argv[1]) != "off")) return 2;
  return kytestore::experiments::metadata_gc::Run(std::string_view(argv[1]) == "on", argv[2]);
}
