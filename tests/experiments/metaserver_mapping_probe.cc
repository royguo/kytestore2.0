#include <algorithm>
#include <array>
#include <chrono>
#include <future>
#include <iomanip>
#include <iostream>
#include <latch>
#include <random>
#include <stdexcept>
#include <thread>

#include "common/system_util.h"
#include "metaserver/blob_validation.h"
#include "metaserver/chunk_control.h"
#include "metaserver/metaserver.h"
#include "metaserver/record_format.h"
#include "metaserver/replica_health.h"
#include "metaserver/sql_store.h"
#include "metastore/mysql.h"
#include "rootserver/rootserver.h"
#include "sdk/core/blob_directory.h"

namespace kytestore::experiments::mapping {
using namespace kyte::meta;
using namespace kyte::metastore;
using Clock = std::chrono::steady_clock;
using Directory = blob::BlobDirectory;

constexpr uint64_t kNamespace = 18931, kBlobs = 32, kGroups = 256, kUnits = 14;
constexpr uint64_t kUnitBytes = 64ULL << 20, kGroupBytes = 8 * kUnitBytes, kMapVersion = kGroups + 1;
constexpr uint32_t kStripe = 512U << 10;

void Check(const auto& status) {
  if (!status.ok()) throw std::runtime_error(status.message);
}
std::string Scalar(MysqlSession& db, std::string_view sql) {
  SqlRows rows;
  Check(db.Query(sql, {}, rows));
  return rows.at(0).back().value();
}
uint64_t GroupId(uint64_t blob, uint64_t index) { return 1 + ((blob - 1) * kGroups + index) * (kUnits + 1); }
GroupRecord Sealed(BlobId id, uint64_t index) {
  GroupRecord g;
  g.blob = id;
  g.state = GroupState::Sealed;
  g.confirmed = g.chunk.mapped_length = g.chunk.seal_length = kGroupBytes;
  g.chunk.seal_revision = index + 1;
  g.chunk.seal_time = 1;
  auto& p = g.chunk.plan;
  p.key = {GroupId(id.low, index), index, 1};
  p.writer_epoch = 1;
  p.blob_start = index * kGroupBytes;
  p.capacity_bytes = kGroupBytes;
  p.replica_type = ReplicaType::EcUaw;
  p.ec = {8, 3, kStripe};
  p.packet_bytes = kStripe / p.ec.data_units;
  p.unit_capacity_bytes = p.redo_capacity_bytes = kUnitBytes;
  p.layout_version = BlobValidation::EcLayoutVersion(p.replica_type);
  auto& uaw = g.chunk.uaw.emplace();
  uaw.protected_length = uaw.parity_prefix = kGroupBytes;
  uaw.version = kGroupBytes / kStripe;
  for (uint16_t i = 0; i < kUnits; ++i) {
    ReplicaSlot slot;
    slot.slot = i;
    slot.role = i < 8 ? UnitRole::Data : i < 11 ? UnitRole::Parity : UnitRole::Redo;
    slot.ordinal = i < 8 ? i : i < 11 ? i - 8 : i - 11;
    const char hex = "0123456789abcdef"[i];
    slot.target = {std::string(31, 'a') + hex, std::string(31, 'b') + hex};
    slot.endpoint = {"127.0.0.1", static_cast<uint16_t>(10300 + i)};
    slot.unit_chunk_id = p.key.chunk_id + i + 1;
    slot.unique_id = slot.unit_chunk_id + 0x100000;
    p.replicas.push_back(slot);
    uaw.units.push_back(
        {p.key, slot, p.writer_epoch, uaw.version, slot.role == UnitRole::Redo ? 0 : kUnitBytes, {}, true});
  }
  g.durable.resize(kUnits, true);
  g.fences.resize(kUnits);
  g.observations.resize(kUnits);
  g.repair_revisions.resize(kUnits);
  g.delete_revisions.resize(kUnits);
  return g;
}

// Seed the records used by read routing with the production codec. The fixture
// represents sealed data and has no pending maintenance or physical CS payload.
void Seed(SqlMetadataStore& store) {
  for (uint64_t blob = 1; blob <= kBlobs; ++blob) {
    const BlobId id{kNamespace, blob};
    for (uint64_t first = 0; first < kGroups; first += 32) {
      Check(store.Run({kNamespace, 30'000'000}, true, [&](Transaction& tx) -> Status {
        if (!first) {
          BlobRecord b;
          b.state.blob = id;
          b.state.replica_type = ReplicaType::EcUaw;
          b.state.ec = {8, 3, kStripe};
          b.state.capacity_bytes = b.state.sealed_prefix_end = kGroups * kGroupBytes;
          b.state.map_version = kMapVersion;
          b.state.link_count = 1;
          b.next_index = kGroups;
          tx.Put({Table::Blob, blob}, b);
        }
        for (uint64_t i = first; i < first + 32; ++i) {
          auto g = Sealed(id, i);
          const auto& p = g.chunk.plan;
          for (const auto& slot : p.replicas) tx.Put({Table::Physical, slot.unit_chunk_id}, p.key.chunk_id);
          tx.Put({Table::Mapping, blob, p.blob_start}, p.key.chunk_id);
          tx.Put({Table::Group, p.key.chunk_id}, std::move(g));
        }
        return {};
      }));
    }
  }
}

void ReportFixture(MysqlSession& db) {
  std::cerr << "persisted_rows=" << Scalar(db, "SELECT COUNT(*) FROM ms_records") << " group_bytes="
            << Scalar(db,
                      "SELECT OCTET_LENGTH(body) FROM ms_records "
                      "WHERE record_key>=X'06' AND record_key<X'07' LIMIT 1")
            << '\n';
}

struct Scenario {
  const char* name;  // Scenario label in the results.
  unsigned groups;   // Number of groups in the workload.
  unsigned calls;    // Number of calls to measure.
  bool open;         // Include open operations in this scenario.
};
constexpr Scenario kScenarios[] = {
    {"get1", 1, 2048, false}, {"get8", 8, 1024, false}, {"open256", kGroups, 1024, true}};

void Request(Directory& directory, Service* local, Scenario s, std::mt19937_64& random, ReadView& view,
             size_t* reply_bytes = nullptr) {
  const uint64_t blob = 1 + random() % kBlobs;
  const uint64_t first = s.open ? 0 : random() % (kGroups - s.groups + 1);
  const BlobId id{kNamespace, blob};
  if (s.open) {
    BlobReadMap map;
    if (local)
      Check(local->OpenRead({kNamespace, 5'000'000}, id, map));
    else {
      memory::InstanceBudget budget(64U << 20);
      Directory::Lease retained(budget);
      Check(directory.OpenRead(id, map, retained));
    }
    if (!map.Valid(id) || map.info.map_version != kMapVersion || map.info.eof != kGroups * kGroupBytes ||
        map.blocks.size() != kGroups / ReadMapBlock::kMaxGroups)
      throw std::runtime_error("incomplete read map");
    size_t index = 0, bytes = 0;
    for (const auto& block : map.blocks) {
      for (const auto& group : block.groups) {
        const auto slice = map.Locate(group.start, 4096);
        if (group.start != index * kGroupBytes || group.group_id != GroupId(blob, index) ||
            slice.chunk_id != group.group_id + 1 || slice.length != 4096)
          throw std::runtime_error("incorrect route");
        ++index;
      }
      if (reply_bytes) {
        RowWriter frame;
        if (!bytes)
          frame(Status{}, uint32_t{0}, map.info, uint32_t(map.blocks.size()));
        else
          frame(uint32_t{1});
        frame(block);
        bytes += frame.data.size();
      }
    }
    if (index != kGroups) throw std::runtime_error("incorrect group count");
    if (reply_bytes) *reply_bytes = bytes;
    return;
  } else {
    const uint64_t inside = s.groups == 1 ? random() % (kGroupBytes - 4096) : 0;
    const ChunkRange range{first * kGroupBytes + inside, s.groups == 1 ? 4096 : s.groups * kGroupBytes, kMapVersion};
    if (local)
      Check(local->GetChunks({kNamespace, 5'000'000}, id, range, view));
    else
      Check(directory.Request(Directory::Wire::Op::GetChunks, id, view, id, range));
  }
  if (reply_bytes) {
    RowWriter frame;
    frame(Status{}, uint32_t{0}, view);
    *reply_bytes = frame.data.size();
  }
  if (view.state.map_version != kMapVersion || view.state.blob.low != blob || view.chunks.size() != s.groups)
    throw std::runtime_error("incorrect mapping page");
  for (size_t i = 0; i < view.chunks.size(); ++i) {
    const auto& g = view.chunks[i];
    if (g.plan.key.chunk_id != GroupId(blob, first + i) || g.plan.blob_start != (first + i) * kGroupBytes ||
        g.mapped_length != kGroupBytes || g.plan.replicas.size() != kUnits || !g.uaw || g.uaw->units.size() != kUnits)
      throw std::runtime_error("incorrect group");
  }
}

void Measure(Directory& directory, Service* local, MysqlSession& monitor, Scenario s, unsigned clients,
             unsigned round) {
  std::latch ready(clients), start(1);
  std::vector<std::future<std::vector<double>>> futures;
  const auto pool_reads = [&] {
    return std::stoull(Scalar(monitor,
                              "SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE "
                              "VARIABLE_NAME='Innodb_buffer_pool_reads'"));
  };
  const auto before = pool_reads();
  try {
    for (unsigned i = 0; i < clients; ++i)
      futures.emplace_back(std::async(std::launch::async, [&, i] {
        ready.count_down();
        start.wait();
        std::mt19937_64 random(20261124 + 4096 * round + i);
        std::vector<double> samples;
        samples.reserve(s.calls / clients);
        for (unsigned n = i; n < s.calls; n += clients) {
          ReadView v;
          const auto begin = Clock::now();
          Request(directory, local, s, random, v);
          samples.push_back(std::chrono::duration<double, std::milli>(Clock::now() - begin).count());
        }
        return samples;
      }));
  } catch (...) {
    start.count_down();
    throw;
  }
  ready.wait();
  const auto begin = Clock::now();
  start.count_down();
  std::vector<double> samples;
  samples.reserve(s.calls);
  for (auto& f : futures) {
    auto batch = f.get();
    samples.insert(samples.end(), batch.begin(), batch.end());
  }
  const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  std::sort(samples.begin(), samples.end());
  const auto percentile = [&](size_t p) { return samples.at((samples.size() * p + 99) / 100 - 1); };
  std::cout << (local ? "service" : "rpc") << ',' << s.name << ',' << round << ',' << clients << ',' << samples.size()
            << ',' << samples.size() / seconds << ',' << percentile(50) << ',' << percentile(95) << ','
            << percentile(99) << ',' << pool_reads() - before << std::endl;
}

// Compare just the group-body portion of GetChunks within the same serializable transaction.
void CompareGroupFetch() {
  MetaStoreOptions options;
  Check(MetaStoreOptions::FromEnvironment(options));
  MysqlPool pool(options);
  std::unique_ptr<MysqlSession> db;
  Check(pool.Acquire(db));
  if (Scalar(*db, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()") != "0")
    throw std::runtime_error("comparison requires an empty scratch database");
  SqlMetadataStore store(options, kNamespace);
  Check(store.ApplySchema());
  const Call call{kNamespace, 5'000'000};
  std::vector<uint64_t> ids;
  Check(store.Run(call, true, [&](Transaction& tx) -> Status {
    for (unsigned i = 0; i < 64; ++i) {
      auto g = Sealed({kNamespace, 1}, i);
      ids.push_back(g.chunk.plan.key.chunk_id);
      g.isolated_slots = i % 2;
      if (g.isolated_slots) g.incidents.push_back({0, i + 1, 100});
      tx.Put({Table::Group, ids.back()}, std::move(g));
    }
    return {};
  }));
  ReportFixture(*db);
  std::cerr << "MySQL " << Scalar(*db, "SELECT VERSION()") << std::endl;
  std::cout << "round,mode,group_selects,calls,p50_ms,p99_ms,writer_commits,innodb_row_lock_waits" << std::endl;
  for (unsigned round = 1; round <= 3; ++round) {
    for (bool batch : {round % 2 == 1, round % 2 == 0}) {
      auto waits = [&] {
        return std::stoull(Scalar(
            *db,
            "SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME='Innodb_row_lock_waits'"));
      };
      const auto before = waits();
      std::atomic<bool> stop{false};
      unsigned writes = 0;
      auto writer = std::async(std::launch::async, [&] {
        while (!stop.load(std::memory_order_relaxed)) {
          Check(store.Run(call, true, [&](Transaction& tx) -> Status {
            const StoreKey key{Table::Group, ids.front()};
            auto g = tx.Required<GroupRecord>(key);
            g.isolated_slots ^= 1;
            tx.Put(key, std::move(g));
            return {};
          }));
          ++writes;
          std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
      });
      struct StopWriter {
        std::atomic<bool>& flag;  // Flag signaling the background writer to finish.
        ~StopWriter() { flag.store(true, std::memory_order_relaxed); }
      } guard{stop};
      std::vector<double> durations;
      for (unsigned n = 0; n < 136; ++n) {
        const auto start = Clock::now();
        Check(store.Run(call, false, [&](Transaction& tx) -> Status {
          std::vector<GroupRecord> rows;
          if (batch)
            rows = tx.ReadGroups(ids);
          else {
            rows.reserve(ids.size());
            for (auto id : ids) rows.push_back(tx.Required<GroupRecord>({Table::Group, id}));
          }
          for (size_t i = 0; i < rows.size(); ++i) {
            if (rows[i].chunk.plan.key.chunk_id != ids[i] ||
                (i && bool(ReplicaHealthPolicy::ReadableSlots(rows[i]) & 1) == bool(i % 2)))
              throw std::runtime_error("batch changed group order or slot mask");
          }
          return {};
        }));
        if (n >= 8) durations.push_back(std::chrono::duration<double, std::milli>(Clock::now() - start).count());
      }
      stop.store(true, std::memory_order_relaxed);
      writer.get();
      std::sort(durations.begin(), durations.end());
      std::cout << round << ',' << (batch ? "batch" : "point") << ',' << (batch ? 1 : ids.size()) << ','
                << durations.size() << ',' << durations[63] << ',' << durations[126] << ',' << writes << ','
                << waits() - before << std::endl;
    }
  }
}
void Run(bool check_only, unsigned calls = 0) {
  MetaStoreOptions db;
  Check(MetaStoreOptions::FromEnvironment(db));
  MysqlPool monitor_pool(db);
  std::unique_ptr<MysqlSession> monitor;
  Check(monitor_pool.Acquire(monitor));
  if (Scalar(*monitor, "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()") != "0")
    throw std::runtime_error("mapping probe requires an empty scratch database");
  std::cerr << "MySQL " << Scalar(*monitor, "SELECT VERSION()")
            << " buffer_pool_bytes=" << Scalar(*monitor, "SELECT @@innodb_buffer_pool_size")
            << " sql_pool=" << db.pool_size << '\n';
  std::unique_ptr<kyte::root::RootStore> registry;
  Check(kyte::root::RootStore::Open(db, kNamespace, registry));
  Check(registry->Schema(kyte::root::RootStore::SchemaAction::Apply));
  SqlMetadataStore store(db, kNamespace);
  Check(store.ApplySchema());
  Seed(store);
  ReportFixture(*monitor);
  kyte::v2::RootServer rs;
  kyte::v2::RootServerOptions opts;
  opts.cluster_id = kNamespace;
  opts.port = 0;
  opts.metastore = db;
  Check(rs.Initialize(opts));
  Check(rs.Start());
  kyte::v2::MetaServerNetworkOptions net;
  net.port = 0;
  net.rootserver_endpoints = {{"127.0.0.1", rs.port()}};
  kyte::root::RootServerClient roots(net.rootserver_endpoints);
  ChunkControl chunks(roots, "127.0.0.1:" + std::to_string(rs.port()), ServiceOptions{}.PhysicalDepth());
  kyte::v2::MetaServer ms;
  Check(ms.Initialize(db, net, chunks));
  Check(ms.Start());
  kyte::root::ServiceDirectory services;
  const auto until = Clock::now() + std::chrono::seconds(15);
  while (!roots.Discover(services).ok() || services.metaservers.empty()) {
    if (Clock::now() >= until) throw std::runtime_error("waiting for MS discovery");
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
  }
  if (services.namespace_id != kNamespace) throw std::runtime_error("unexpected probe namespace");
  memory::InstanceBudget memory(256U << 20);
  Directory directory(memory, net.rootserver_endpoints, 5000);
  std::mt19937_64 random(20261124);
  for (auto s : kScenarios) {
    ReadView view;
    size_t bytes = 0;
    const unsigned warmups = check_only ? 1 : 32;
    for (unsigned i = 0; i < warmups; ++i)
      Request(directory, nullptr, s, random, view, i + 1 == warmups ? &bytes : nullptr);
    std::cerr << s.name << " reply_body_bytes=" << bytes << '\n';
  }
  if (check_only) return;
  std::cout << std::fixed << std::setprecision(3)
            << "path,case,round,clients,calls,ops_per_second,p50_ms,p95_ms,p99_ms,buffer_pool_reads" << std::endl;
  for (unsigned round = 1; round <= 3; ++round) {
    for (size_t i = 0; i < std::size(kScenarios); ++i) {
      auto s = kScenarios[(i + round - 1) % std::size(kScenarios)];
      if (calls) s.calls = calls;
      if (round == 2) Measure(directory, ms.Api(), *monitor, s, 1, round);
      for (unsigned clients : (round == 2 ? std::array{8U, 1U} : std::array{1U, 8U}))
        Measure(directory, nullptr, *monitor, s, clients, round);
      if (round != 2) Measure(directory, ms.Api(), *monitor, s, 1, round);
    }
  }
}
}  // namespace kytestore::experiments::mapping

int main(int argc, char** argv) try {
  if (argc == 3 && std::string_view(argv[1]) == "--calls-per-scenario") {
    uint64_t calls;
    if (!kytestore::SystemUtil::ParseUnsigned(argv[2], calls) || calls < 8 || calls > 1000000) return 2;
    kytestore::experiments::mapping::Run(false, static_cast<unsigned>(calls));
    return 0;
  }
  if (argc == 2 && std::string_view(argv[1]) == "--compare-group-fetch") {
    kytestore::experiments::mapping::CompareGroupFetch();
    return 0;
  }
  if (argc > 2 || (argc == 2 && std::string_view(argv[1]) != "--check")) return 2;
  kytestore::experiments::mapping::Run(argc == 2);
  return 0;
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
