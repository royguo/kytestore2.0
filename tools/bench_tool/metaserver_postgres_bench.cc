#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "../../tests/ut/common/metaserver_fixture.h"
#include "common/system_util.h"
#include "metaserver/sql_store.h"
#include "metastore/sql.h"

namespace kytestore::benchmarks::metaserver {
using namespace tests::meta_fixture;
using Clock = std::chrono::steady_clock;
enum class Op { Create, Read, Work, Poll };
static constexpr std::array<std::string_view, 4> kNames{"create", "open_read", "work", "poll"};
struct Sample {
  Op op{};               // Logical operation timed from first attempt to committed answer.
  uint64_t us = 0;       // End-to-end latency in microseconds, including retries.
  uint64_t result = 0;   // Created Blob sequence or claimed ticket ID for post-run verification.
  unsigned retries = 0;  // Busy replies or transient empty claims retried for this operation.
};

static void Check(const auto& s) {
  if (!s.ok()) throw std::runtime_error(s.message);
}

static Op Operation(std::string_view mode, size_t i) {
  if (mode == "mixed") {
    constexpr std::array mix{Op::Read, Op::Create, Op::Read, Op::Work};
    return mix[i % mix.size()];
  }
  const auto at = std::ranges::find(kNames, mode);
  if (at == kNames.end()) throw std::invalid_argument("unknown MS workload");
  return Op(at - kNames.begin());
}

static uint64_t WalPosition(kyte::metastore::SqlPool& pool) {
  std::unique_ptr<kyte::metastore::SqlSession> db;
  Check(pool.Acquire(db));
  kyte::metastore::SqlRows rows;
  Check(db->Query("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')", {}, rows));
  return std::stoull(rows.at(0).at(0).value());
}

static BlobId SeedMappedGroups(Fixture& f, const std::string& name, unsigned group_count) {
  if (group_count == 1) return f.SeedSealedGroup(name);
  BlobId id;
  Check(f.a->CreateBlob(f.Mut(), {group_count * f.options.unit_capacity, ReplicaType::Replica, name, {}, 3}, id));
  SessionLease lease;
  Check(f.a->CreateSession(f.Mut(), name, lease));
  Decision<WriteView> opened;
  Check(f.a->OpenWrite(f.Mut(), id, lease.session_id, opened));
  const auto& writer = std::get<WriteView>(opened);
  if (!writer.grant || writer.grant->groups.size() != group_count)
    throw std::runtime_error("unexpected mapped Group count");
  WriterProgress progress{{writer.owner, writer.view.state.map_version, 0}};
  progress.unpublished.emplace();
  for (const auto& g : writer.grant->groups) {
    f.chunks.CreateUnits(g);
    progress.unpublished->completed.push_back(f.chunks.Write(g.plan, std::string(4096, 's')));
  }
  progress.unpublished->started = group_count;
  progress.tail = std::move(progress.unpublished->completed.back());
  progress.unpublished->completed.pop_back();
  Decision<AdoptedEnd> end;
  Check(f.a->CloseWriter(f.Mut(), progress, end));
  if (std::get<AdoptedEnd>(end).adopted_end != uint64_t{4096} * group_count)
    throw std::runtime_error("Close lost a mapped Group");
  return id;
}

// Exercise the catalog -> physical -> GC dependency for a naturally detached Group, followed by final Blob removal.
// Separate phase timers exclude fixture creation, periodic wake intervals and the configured idle delay between slices.
static int MeasureReclamation(Fixture& f, SqlMetadataStore& store, size_t count, unsigned group_count) {
  std::vector<BlobId> ids;
  const auto total_groups = count * group_count;
  for (size_t i = 0; i < count; ++i) ids.push_back(SeedMappedGroups(f, "reclaim/" + std::to_string(i), group_count));
  const auto drain_physical = [&] {
    uint32_t processed;
    do {
      Check(f.b->ProcessReplicaWork(f.call, "reclaim-worker", ServiceOptions::kMaxWorkClaim, processed));
    } while (processed);
  };
  drain_physical();
  if (f.chunks.units.size() != total_groups * 3) throw std::runtime_error("wrong number of sealed replicas");

  const auto has_rows = [&](Table table) {
    bool present = false;
    Check(store.Run(f.call, false, [&](Transaction& tx) -> Status {
      present = !tx.Keys({table}, {table, UINT64_MAX}, 1).empty();
      return {};
    }));
    return present;
  };
  const auto maintain = [&](Table queue) {
    const auto limit = Clock::now() + std::chrono::minutes(2);
    do {
      Check(f.a->Maintain(f.call, 256));
      if (Clock::now() >= limit) throw std::runtime_error("catalog task drain timed out");
    } while (has_rows(queue));
  };
  const auto collect = [&](Table objects) {
    const auto limit = Clock::now() + std::chrono::minutes(2);
    do {
      GcRound round;
      Check(f.a->Collector().Run(f.call, "reclaim-gc", round));
      if (Clock::now() >= limit) throw std::runtime_error("metadata GC timed out");
      if (!round.examined) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    } while (has_rows(objects));
  };
  std::cout << "phase,items,seconds,items_per_second\n";
  const auto measure = [](std::string_view phase, size_t items, auto work) {
    const auto start = Clock::now();
    work();
    const double seconds = std::chrono::duration<double>(Clock::now() - start).count();
    std::cout << phase << ',' << items << ',' << seconds << ',' << items / seconds << std::endl;
  };
  measure("truncate_blob", count, [&] {
    for (auto id : ids) {
      Decision<AdoptedEnd> cut;
      Check(f.a->TruncateBlob(f.Mut(), id, 0, f.Guard(id), cut));
      if (std::get<AdoptedEnd>(cut).adopted_end != 0) throw std::runtime_error("truncate did not release Group");
    }
  });
  measure("retire_detached_group", total_groups, [&] { maintain(Table::Detached); });
  measure("delete_bound_unit", total_groups * 3, drain_physical);
  if (!f.chunks.units.empty()) throw std::runtime_error("a deleted replica remains on the simulated disk");
  measure("collect_group", total_groups, [&] { collect(Table::Group); });
  measure("delete_blob", count, [&] {
    for (auto id : ids) {
      Decision<std::monostate> result;
      Check(f.a->DeleteBlob(f.Mut(), id, result));
      if (!std::holds_alternative<std::monostate>(result)) throw std::runtime_error("unexpected pending DeleteBlob");
    }
  });
  measure("reclaim_empty_prefix", count, [&] { maintain(Table::Reclaim); });
  measure("collect_blob", count, [&] { collect(Table::Blob); });
  if (has_rows(Table::Work) || has_rows(Table::Physical) || has_rows(Table::GcMember))
    throw std::runtime_error("collected Group retains tickets, ownership or physical mappings");
  return 0;
}

static void Measure(Service& ms, const Call& c, std::span<const BlobId> routes, size_t i, Sample& sample) {
  // Retry the same mutation or the same claimed receipt. Claiming again after a failed receipt measures a different
  // job.
  const Mutation m{c, {(i + 2) * UINT64_C(11400714819323198485), i + 1}};
  std::vector<ReplicaWork> jobs;
  const auto begin = Clock::now();
  for (;;) {
    Status s;
    if (sample.op == Op::Create) {
      BlobId id;
      const auto name = "create/" + std::to_string(i);
      s = ms.CreateBlob(m, {65536, ReplicaType::Replica, name, {}, 3}, id);
      sample.result = id.low;
    } else if (sample.op == Op::Read) {
      BlobReadMap map;
      const auto id = routes[i % routes.size()];
      s = ms.OpenRead(c, id, map);
      if (s.ok() && (!map.Valid(id) || map.info.eof != 4096 || map.blocks.size() != 1))
        throw std::runtime_error("incorrect read map");
    } else {
      if (jobs.empty()) s = ms.ClaimWork(c, "benchmark", 1, jobs);
      if (s.ok() && sample.op == Op::Poll) {
        if (!jobs.empty()) throw std::runtime_error("unexpected work in empty queue");
      } else if (s.ok() && !jobs.empty()) {
        const auto& w = jobs.front();
        const auto length = std::get<SealWork>(w.action).seal_length;
        s = ms.ReportWork(c, w.ticket, w.target, {},
                          UnitWorkReceipt{w.target, w.ticket.decision_revision, length, true});
        sample.result = w.ticket.task_id;
      } else if (s.ok()) {
        s = {KYTESTORE_BUSY, "another worker is selecting a due ticket"};
      }
    }
    if (s.ok()) break;
    if (s.code != KYTESTORE_BUSY || Clock::now() - begin > std::chrono::seconds(30)) Check(s);
    ++sample.retries;
    std::this_thread::sleep_for(std::chrono::microseconds(100 + (i * 29 + sample.retries * 67) % 1000));
  }
  sample.us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count();
}

// Time only ReportResults on three equally sized sets of replica slots. A real Group decision and physical
// proof exist for each ticket. The second set simulates an already confirmed donor with a pending ticket.
static int MeasureSealReceipts(Fixture& f, kyte::meta::SqlMetadataStore& store, size_t count) {
  constexpr size_t kPage = 32;
  constexpr std::array<std::string_view, 3> kReceiptNames{"new_donor", "known_donor", "completed_replay"};
  std::array<std::vector<WorkResult>, kReceiptNames.size()> receipts;
  for (size_t i = 0; i < count; ++i) f.SeedSealedGroup("receipts/" + std::to_string(i));
  std::vector<ReplicaWork> work;
  for (;;) {
    Check(f.a->ClaimWork(f.call, "receipt-benchmark", ServiceOptions::kMaxWorkClaim, work));
    if (work.empty()) break;
    for (auto& w : work) {
      WorkEvidence proof;
      Check(f.chunks.ApplyWork(f.call, w, proof));
      receipts.at(w.target.replica.slot).push_back({std::move(w), {}, std::move(proof)});
    }
  }
  for (const auto& slot : receipts)
    if (slot.size() != count) throw std::runtime_error("incomplete receipt fixture");

  std::cout << "page,state,tickets,elapsed_us\n";
  for (size_t offset = 0; offset < count; offset += kPage) {
    const auto page = offset / kPage;
    const auto batch = [&](size_t slot) {
      return std::span(receipts[slot]).subspan(offset, std::min(kPage, count - offset));
    };
    Check(f.a->ReportResults(f.call, batch(2)));
    Check(store.Run(f.call, true, [&](Transaction& tx) -> Status {
      for (const auto& result : batch(1)) {
        const StoreKey key{Table::Group, result.work.target.chunk.chunk_id};
        auto g = tx.Required<GroupRecord>(key);
        g.durable[1] = true;
        g.source_revision = g.NextDecision();
        tx.Put(key, std::move(g));
      }
      return {};
    }));
    // Rotate the order on every page so no condition always uses the warmest session or Group buffers.
    for (size_t turn = 0; turn < kReceiptNames.size(); ++turn) {
      const auto slot = (turn + page) % kReceiptNames.size();
      const auto rows = batch(slot);
      const auto begin = Clock::now();
      Check(f.a->ReportResults(f.call, rows));
      const auto us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count();
      std::cout << page << ',' << kReceiptNames[slot] << ',' << rows.size() << ',' << us << '\n';
    }
  }
  Check(store.ReadMapSnapshot(f.call, [&](Transaction& tx) -> Status {
    if (!tx.Keys({Table::Ready}, {Table::Ready, UINT64_MAX}, 1).empty()) return {KYTESTORE_CONFLICT, "pending work"};
    for (const auto& r : receipts.front()) {
      const auto& g = tx.Required<GroupRecord>({Table::Group, r.work.target.chunk.chunk_id});
      if (g.source_revision != 4 || !std::ranges::all_of(g.durable, [](bool set) { return set; }))
        return {KYTESTORE_CONFLICT, "missing donor or repeated source revision"};
    }
    return {};
  }));
  return 0;
}

static int Run(std::string_view mode, unsigned threads, size_t count, const ServiceOptions& allocation) {
  kyte::metastore::MetaStoreOptions options;
  Check(kyte::metastore::MetaStoreOptions::FromEnvironment(options));
  options.pool_size = (threads + 1) / 2;
  options.io_timeout_seconds = 30;
  kyte::meta::SqlMetadataStore first(options, 7), second(options, 7);
  Check(first.ApplySchema());
  Fixture f(first, second, 7);
  f.options.claim_lease_us = 300000000;
  f.options.id_batch_size = allocation.id_batch_size;
  f.options.id_low_watermark = allocation.id_low_watermark;
  constexpr unsigned kMappedGroups = 16;
  if (mode == "reclaim_groups") f.options.writer_group_window = kMappedGroups;
  f.Restart();
  if (mode == "reclaim" || mode == "reclaim_groups") {
    if (threads != 1) throw std::invalid_argument("reclaim measures one catalog and physical worker");
    return MeasureReclamation(f, first, count, mode == "reclaim" ? 1 : kMappedGroups);
  }
  if (mode == "seal_receipts") {
    if (threads != 1) throw std::invalid_argument("seal_receipts measures one receipt coordinator");
    return MeasureSealReceipts(f, first, count);
  }
  std::vector<Sample> samples(count);
  for (size_t i = 0; i < count; ++i) samples[i].op = Operation(mode, i);
  const size_t jobs = std::ranges::count(samples, Op::Work, &Sample::op);
  const size_t reads = std::ranges::count(samples, Op::Read, &Sample::op);
  BlobId bootstrap;
  Check(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "bootstrap", {}, 3}, bootstrap));
  std::vector<BlobId> routes;
  for (size_t n = 0; n < std::max((jobs + 2) / 3, std::min<size_t>(reads, 32)); ++n)
    routes.push_back(f.SeedSealedGroup("seed/" + std::to_string(n)));
  kyte::metastore::SqlPool stats(options);
  const auto wal_start = WalPosition(stats);
  std::atomic<size_t> next{0};
  std::barrier start(threads + 1);
  std::vector<std::thread> clients;
  std::vector<std::exception_ptr> errors(threads);
  for (unsigned w = 0; w < threads; ++w)
    clients.emplace_back([&, w] {
      auto& ms = w % 2 ? *f.b : *f.a;
      start.arrive_and_wait();
      try {
        for (size_t i; (i = next.fetch_add(1)) < count;) Measure(ms, f.call, routes, i, samples[i]);
      } catch (...) {
        errors[w] = std::current_exception();
      }
    });
  const auto begin = Clock::now();
  start.arrive_and_wait();
  for (auto& client : clients) client.join();
  const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  const auto wal_bytes = WalPosition(stats) - wal_start;
  for (auto& err : errors)
    if (err) std::rethrow_exception(err);
  std::cout << "workload,threads,op,count,seconds,ops_per_second,p50_us,p99_us,retries,run_wal_bytes,"
               "range_starts,range_start_p99_us\n";
  for (size_t k = 0; k < kNames.size(); ++k) {
    std::vector<uint64_t> times, ids, starts;
    unsigned retries = 0;
    for (size_t i = 0; i < count; ++i) {
      const auto& s = samples[i];
      if (s.op != Op(k)) continue;
      times.push_back(s.us);
      retries += s.retries;
      if (s.op == Op::Work || s.op == Op::Create) ids.push_back(s.result);
      if (s.op == Op::Create) {
        // Each run owns an empty namespace and both instances use the same batch size.
        if ((s.result - 1) % allocation.id_batch_size == 0) starts.push_back(s.us);
        BlobId id;
        Check(f.b->LookupBlobId(f.call, "create/" + std::to_string(i), id));
        if (id.high != f.call.namespace_id || id.low != s.result) throw std::runtime_error("incorrect name binding");
      }
    }
    if (times.empty()) continue;
    std::ranges::sort(ids);
    if (!ids.empty() && (!ids.front() || std::adjacent_find(ids.begin(), ids.end()) != ids.end()))
      throw std::runtime_error("duplicate Blob or claimed ticket");
    std::ranges::sort(times);
    std::ranges::sort(starts);
    std::cout << mode << ',' << threads << ',' << kNames[k] << ',' << times.size() << ',' << seconds << ','
              << times.size() / seconds << ',' << times[(times.size() - 1) / 2] << ','
              << times[(99 * times.size() - 1) / 100] << ',' << retries << ',' << wal_bytes << ',' << starts.size()
              << ',';
    if (!starts.empty()) std::cout << starts[(99 * starts.size() - 1) / 100];
    std::cout << '\n';
  }
  return 0;
}
}  // namespace kytestore::benchmarks::metaserver

int main(int argc, char** argv) try {
  uint64_t threads, count;
  if ((argc != 4 && argc != 6) || !kytestore::SystemUtil::ParseUnsigned(argv[2], threads) || !threads ||
      threads > 128 || !kytestore::SystemUtil::ParseUnsigned(argv[3], count) || !count || count > 1000000)
    throw std::invalid_argument("expected WORKLOAD THREADS(1..128) OPERATIONS(1..1000000)");
  kyte::meta::ServiceOptions options;
  if (argc == 6 && (!kytestore::SystemUtil::ParseUnsigned(argv[4], options.id_batch_size) ||
                    !kytestore::SystemUtil::ParseUnsigned(argv[5], options.id_low_watermark) || !options.Valid()))
    throw std::invalid_argument("expected positive BATCH and LOW_WATERMARK below BATCH");
  return kytestore::benchmarks::metaserver::Run(argv[1], threads, count, options);
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
