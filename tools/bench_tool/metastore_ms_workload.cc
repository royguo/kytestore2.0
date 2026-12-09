#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "../../tests/ut/common/metaserver_fixture.h"
#include "../../tests/ut/common/metaserver_open_fixture.h"
#include "common/system_util.h"
#include "metastore_bench_backend.h"
#include "metastore_open_sizes.h"
#include "metastore_profile.h"

namespace kytestore::benchmarks::metaserver {
using namespace tests::meta_fixture;
using Clock = std::chrono::steady_clock;
enum class Op {
  Create,
  Read,
  Work,
  Poll,
  Close,
  Claim,
  Report,
  WorkBatch,
  OpenWrite,
  Delete,
  PrepareGroup,
  CommitGroup
};
static constexpr std::array<std::string_view, 12> kNames{"create",     "open_read", "work",          "poll",
                                                         "close",      "claim",     "report",        "work_batch",
                                                         "open_write", "delete",    "prepare_group", "commit_group"};
struct Sample {
  Op op{};                  // Logical operation timed from first attempt to committed answer.
  uint64_t us = 0;          // End-to-end latency in microseconds, including retries.
  uint64_t result = 0;      // Created Blob sequence or claimed ticket ID for post-run verification.
  unsigned retries = 0;     // Busy replies or transient empty claims retried for this operation.
  uint64_t group = 0;       // Group whose Seal outcome is verified after the timed interval.
  uint16_t slot = 0;        // Physical slot in that Group.
  OperationId create_id{};  // Original operation from one simulated SDK, retained for peer replay.
  bool name_taken = false;  // Create received the durable AlreadyExists decision for this operation.
};

static void Check(const auto& s) {
  if (!s.ok()) throw std::runtime_error(s.message);
}

static Op Operation(std::string_view mode, size_t i) {
  if (mode == "open_write_large") return Op::OpenWrite;
  if (mode == "create_contended") return Op::Create;
  if (mode == "mixed") {
    constexpr std::array mix{Op::Read, Op::Create, Op::Read, Op::Work};
    return mix[i % mix.size()];
  }
  const auto at = std::ranges::find(kNames, mode);
  if (at == kNames.end()) throw std::invalid_argument("unknown MS workload");
  return Op(at - kNames.begin());
}

static WriterProgress StageGroups(Fixture& f, const std::string& name, unsigned group_count) {
  BlobId id;
  f.SeedMutation([&](const Mutation& m) {
    return f.a->CreateBlob(m, {group_count * f.options.unit_capacity, ReplicaType::Replica, name, {}, 3}, id);
  });
  SessionLease lease;
  f.SeedMutation([&](const Mutation& m) { return f.a->CreateSession(m, name, lease); });
  Decision<WriteView> opened;
  f.SeedMutation([&](const Mutation& m) { return f.a->OpenWrite(m, id, lease.session_id, opened); });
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
  return progress;
}

static BlobId SeedMappedGroups(Fixture& f, const std::string& name, unsigned group_count) {
  if (!f.options.writer_group_window) return f.SeedSealedGroup(name);
  auto progress = StageGroups(f, name, group_count);
  Decision<AdoptedEnd> end;
  f.SeedMutation([&](const Mutation& m) { return f.a->CloseWriter(m, progress, end); });
  if (std::get<AdoptedEnd>(end).adopted_end != uint64_t{4096} * group_count)
    throw std::runtime_error("Close lost a mapped Group");
  return progress.position.owner.blob;
}

// Exercise the catalog -> physical -> GC dependency for a naturally detached Group, followed by final Blob removal.
// Separate phase timers exclude fixture creation, periodic wake intervals and the configured idle delay between slices.
static int MeasureReclamation(Fixture& f, MetadataStore& store, size_t count, unsigned group_count) {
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

static Mutation Request(const Call& c, size_t i) { return {c, {(i + 2) * UINT64_C(11400714819323198485), i + 1}}; }

static Status TimeStage(StageProfile* profile, Stage stage, const auto& action) {
  if (!profile) return action();
  auto& cost = (*profile)[static_cast<size_t>(stage)];
  current_stage = &cost;
  const auto begin = Clock::now();
  const auto s = action();
  current_stage = nullptr;
  cost.latency_us.push_back(std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - begin).count());
  cost.busy += s.code == KYTESTORE_BUSY;
  return s;
}

static Status Confirm(Service& ms, const Call& call, const ReplicaWork& w) {
  const auto length = std::get<SealWork>(w.action).seal_length;
  return ms.ReportWork(call, w.ticket, w.target, {},
                       UnitWorkReceipt{w.target, w.ticket.decision_revision, length, true});
}

// Drop precisely the successful reply after the provider has durably published the four Create keys.
class LostCreateReply final : public MetadataStore {
 public:
  explicit LostCreateReply(MetadataStore& store) : store_(store) {}
  Status ReserveIds(const Call& c, IdKind kind, uint64_t count, IdRange& out) override {
    return store_.ReserveIds(c, kind, count, out);
  }
  Status Run(const Call& c, bool write, const std::function<Status(Transaction&)>& fn) override {
    return store_.Run(c, write, fn);
  }
  std::optional<Status> TryCreateBlob(const Call& c, const BlobCreateRows& rows) override {
    auto s = store_.TryCreateBlob(c, rows);
    if (s && s->ok()) return Status{KYTESTORE_OUTCOME_UNKNOWN, "test dropped the durable Create reply"};
    return s;
  }

 private:
  MetadataStore& store_;  // Real provider whose durable outcome the test subsequently recovers.
};

static void VerifyCreateRecovery(Fixture& f, MetadataStore& store) {
  constexpr auto lost = "contract/lost";
  const auto mutation = Request(f.call, 420);
  const kytestore::BlobCreateOptions options{65536, ReplicaType::Replica, lost, {}, 3};
  BlobId id, recovered, current;
  {
    LostCreateReply link(store);
    Fixture sender(link, store, f.call.cluster_id);
    if (sender.a->CreateBlob(mutation, options, id).code != KYTESTORE_OUTCOME_UNKNOWN || id.low)
      throw std::runtime_error("lost Create acknowledgement did not leave an uncertain outcome");
  }
  // Independent adapters start over an already occupied catalog with fresh ID ranges.
  auto providers = OpenBenchStores(2, f.call.cluster_id);
  Fixture fresh(*providers.first, *providers.second, f.call.cluster_id);
  Check(fresh.b->LookupBlobId(f.call, lost, current));
  if (fresh.a->CreateBlob(Request(f.call, 421), options, id).code != KYTESTORE_ALREADY_EXISTS)
    throw std::runtime_error("cold adapter replaced a committed binding");
  Check(fresh.a->CreateBlob(mutation, options, recovered));
  if (!current.low || recovered.low != current.low || recovered.high != current.high)
    throw std::runtime_error("lost reply allocated a second Blob on restart");
  kytestore::BlobNamePage names;
  Check(fresh.b->ListBlobNames(f.call, current, {}, 8, names));
  if (names.has_more || names.names != std::vector<std::string>{lost})
    throw std::runtime_error("lost reply broke the reverse alias");
  Decision<std::monostate> moved;
  Check(fresh.b->RenameBlob(Request(f.call, 422), current, lost, "contract/recovered", RenameMode::NoReplace, moved));
  // Use the MS with a warm ID allocator to exercise its normal Create path after the name becomes free.
  Check(fresh.a->CreateBlob(mutation, options, recovered));
  if (recovered.high != current.high || recovered.low != current.low ||
      fresh.a->LookupBlobId(f.call, lost, id).code != KYTESTORE_NOT_FOUND)
    throw std::runtime_error("replaying Create after rename recreated the old name");
  if (fresh.a->CreateBlob(Request(f.call, 421), options, id).code != KYTESTORE_ALREADY_EXISTS)
    throw std::runtime_error("renaming the winner erased a durable rejection");
  Check(fresh.a->CreateBlob(Request(f.call, 423), options, id));
  if (id.low == current.low) throw std::runtime_error("reusing a released name reused its Blob ID");
}

static void RaceCreateArguments(Fixture& f) {
  const auto operation = Request(f.call, 430);
  std::array<std::string_view, 2> names{"contract/argument-a", "contract/argument-b"};
  std::array<Status, 2> replies;
  std::array<BlobId, 2> ids{};
  std::barrier gate(2);
  const auto create = [&](size_t i, Service& ms) {
    gate.arrive_and_wait();
    const auto until = Clock::now() + std::chrono::seconds(10);
    do {
      replies[i] = ms.CreateBlob(operation, {65536, ReplicaType::Replica, names[i], {}, 3}, ids[i]);
    } while (replies[i].code == KYTESTORE_BUSY && Clock::now() < until);
  };
  std::thread peer([&] { create(1, *f.b); });
  create(0, *f.a);
  peer.join();
  const size_t winner = replies[0].ok() ? 0 : 1;
  BlobId observed;
  if (!replies[winner].ok() || replies[1 - winner].code != KYTESTORE_CONFLICT)
    throw std::runtime_error("one operation ID published different arguments");
  Check(f.b->LookupBlobId(f.call, names[winner], observed));
  if (!observed.low || observed.low != ids[winner].low ||
      f.a->LookupBlobId(f.call, names[1 - winner], observed).code != KYTESTORE_NOT_FOUND)
    throw std::runtime_error("rejected operation arguments left a binding");
}

static int VerifyContracts(Fixture& f, MetadataStore& store) {
  // Race both instances with the same operation and with distinct operations for the same name.
  // Retry only available work; contention never changes the operation identity or its arguments.
  constexpr size_t kCallers = 8;
  for (bool same : {true, false}) {
    std::array<BlobId, kCallers> ids{};
    std::array<Status, kCallers> statuses{};
    std::barrier start(kCallers);
    std::vector<std::thread> callers;
    const std::string name = same ? "contract/shared-id" : "contract/shared-name";
    const auto mutation = [&](size_t i) { return Request(f.call, same ? 100 : 200 + i); };
    for (size_t i = 0; i < kCallers; ++i)
      callers.emplace_back([&, i] {
        start.arrive_and_wait();
        const auto deadline = Clock::now() + std::chrono::seconds(10);
        do {
          statuses[i] =
              (i % 2 ? f.b : f.a)->CreateBlob(mutation(i), {65536, ReplicaType::Replica, name, {}, 3}, ids[i]);
        } while (statuses[i].code == KYTESTORE_BUSY && Clock::now() < deadline);
      });
    for (auto& thread : callers) thread.join();
    BlobId published;
    Check(f.b->LookupBlobId(f.call, name, published));
    size_t winners = 0;
    for (size_t i = 0; i < kCallers; ++i) {
      BlobId replay;
      auto s = f.a->CreateBlob(mutation(i), {65536, ReplicaType::Replica, name, {}, 3}, replay);
      if (s.code != statuses[i].code || (!s.ok() && s.code != KYTESTORE_ALREADY_EXISTS))
        throw std::runtime_error("create race lost a durable outcome");
      if (!s.ok()) continue;
      ++winners;
      if (ids[i].high != published.high || ids[i].low != published.low || replay.high != published.high ||
          replay.low != published.low)
        throw std::runtime_error("competing creates published different identities");
    }
    if (winners != (same ? kCallers : 1)) throw std::runtime_error("incorrect number of create winners");
    BlobId other;
    if (f.b->CreateBlob(mutation(0), {65536, ReplicaType::Replica, name + "-changed", {}, 3}, other).code !=
        KYTESTORE_CONFLICT)
      throw std::runtime_error("operation digest was not fenced");
  }
  // Exercise both directions of an old Create read version across two independent adapters:
  // a peer inserts a previously absent name, then moves away a name previously known occupied.
  BlobId anchor, peer, result;
  Check(f.a->CreateBlob(Request(f.call, 400), {65536, ReplicaType::Replica, "contract/anchor", {}, 3}, anchor));
  Check(f.b->CreateBlob(Request(f.call, 401), {65536, ReplicaType::Replica, "contract/peer", {}, 3}, peer));
  if (f.a->CreateBlob(Request(f.call, 402), {65536, ReplicaType::Replica, "contract/peer", {}, 3}, result).code !=
      KYTESTORE_ALREADY_EXISTS)
    throw std::runtime_error("a stale absence replaced a peer's name");
  Check(f.a->CreateBlob(Request(f.call, 403), {65536, ReplicaType::Replica, "contract/reuse", {}, 3}, anchor));
  Decision<std::monostate> moved;
  Check(
      f.b->RenameBlob(Request(f.call, 404), anchor, "contract/reuse", "contract/moved", RenameMode::NoReplace, moved));
  Check(f.a->CreateBlob(Request(f.call, 405), {65536, ReplicaType::Replica, "contract/reuse", {}, 3}, result));
  BlobId observed;
  Check(f.b->LookupBlobId(f.call, "contract/moved", observed));
  if (result.low == anchor.low || observed.low != anchor.low)
    throw std::runtime_error("a stale collision hid a released name");
  RaceCreateArguments(f);
  VerifyCreateRecovery(f, store);
  SeedMappedGroups(f, "contract/ready", 1);
  std::vector<uint64_t> verified;
  uint64_t group_id = 0;
  for (unsigned slot = 0; slot < 3; ++slot) {
    std::vector<ReplicaWork> work;
    Check(f.a->ClaimWork(f.call, "contract", 1, work));
    if (work.size() != 1) throw std::runtime_error("sparse ready queue hid a ticket");
    auto ticket = work.front();
    verified.push_back(ticket.ticket.task_id);
    group_id = ticket.target.chunk.chunk_id;
    ++ticket.ticket.claim_generation;
    if (Confirm(*f.b, f.call, ticket).code != KYTESTORE_CONFLICT) throw std::runtime_error("stale claim accepted");
    Check(Confirm(*f.b, f.call, work.front()));
    Check(Confirm(*f.a, f.call, work.front()));
  }
  std::ranges::sort(verified);
  std::vector<ReplicaWork> empty;
  Check(f.b->ClaimWork(f.call, "contract-empty", 1, empty));
  if (!empty.empty() || std::adjacent_find(verified.begin(), verified.end()) != verified.end())
    throw std::runtime_error("completed Seal was claimed twice");
  Check(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    auto rows = tx.Range({Table::Group, group_id}, {Table::Group, group_id}, 1);
    if (rows.size() != 1) return {KYTESTORE_CORRUPTION, "missing Group after confirmations"};
    const auto& g = std::get<GroupRecord>(rows.front().second);
    if (g.durable.size() != 3 || !std::ranges::all_of(g.durable, [](bool ok) { return ok; }) ||
        !g.ValidDecisionRevisions() || g.source_revision != 4 ||
        !tx.Range({Table::Ready}, {Table::Ready, UINT64_MAX}, 1).empty())
      return {KYTESTORE_CORRUPTION, "lost Group evidence or retained ready index"};
    return {};
  }));
  return 0;
}

static constexpr unsigned kSealBatch = 16;
static void MeasureSealBatch(Service& ms, const Call& c, std::span<ReplicaWork> accepted, Sample& sample,
                             StageProfile* profile) {
  const auto start = Clock::now();
  std::vector<ReplicaWork> claimed;
  while (!accepted.empty()) {
    Status s;
    if (claimed.empty()) {
      s = TimeStage(profile, Stage::Claim, [&] { return ms.ClaimWork(c, "batch", accepted.size(), claimed); });
      if (s.ok() && claimed.empty()) {
        if (profile) ++(*profile)[static_cast<size_t>(Stage::Claim)].empty;
        s = {KYTESTORE_BUSY, "empty claim while other workers hold candidates"};
      }
    }
    if (s.ok()) {
      // Preserve the original tickets across retries. ReportResults can partition and reorder its input.
      std::vector<WorkResult> receipts;
      for (const auto& w : claimed) {
        auto length = std::get<SealWork>(w.action).seal_length;
        receipts.push_back({w, {}, UnitWorkReceipt{w.target, w.ticket.decision_revision, length, true}});
      }
      s = TimeStage(profile, Stage::Report, [&] { return ms.ReportResults(c, receipts); });
    }
    if (s.ok()) {
      std::move(claimed.begin(), claimed.end(), accepted.begin());
      accepted = accepted.subspan(claimed.size());
      claimed.clear();
    } else {
      if (s.code != KYTESTORE_BUSY || Clock::now() - start > std::chrono::seconds(30)) Check(s);
      ++sample.retries;
      std::this_thread::sleep_for(std::chrono::microseconds(100 + (sample.retries * 67) % 1000));
    }
  }
  sample.us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count();
}

struct GroupMutation {
  PrepareChunkGroupRequest prepare;  // Successor to the active Group, with its writer and map revision.
  CommitChunkGroupRequest commit;    // Initial candidate and the exact physical identities returned by Create.
};

static void Measure(Service& ms, const Call& c, std::span<const BlobId> routes, std::span<const WriterProgress> writers,
                    std::span<const WriterOpenFixture> opens, std::span<const GroupMutation> groups,
                    std::span<ReplicaWork> tickets, size_t i, Sample& sample, unsigned creates_per_name,
                    StageProfile* profile) {
  // Retry the same mutation or the same claimed receipt. Claiming again after a failed receipt measures a different
  // job.
  if (sample.op == Op::WorkBatch) {
    MeasureSealBatch(ms, c, tickets.subspan(i * kSealBatch, kSealBatch), sample, profile);
    return;
  }
  const Mutation m = sample.op == Op::Create ? Mutation{c, sample.create_id} : Request(c, i);
  std::vector<ReplicaWork> jobs;
  if (sample.op == Op::Report) jobs.push_back(tickets[i]);
  const auto begin = Clock::now();
  for (;;) {
    Status s;
    if (sample.op == Op::Create) {
      BlobId id;
      const auto name = "create/" + std::to_string(i / creates_per_name);
      s = TimeStage(profile, Stage::Create, [&] {
        return ms.CreateBlob(m, {65536, ReplicaType::Replica, name, {}, 3}, id);
      });
      sample.result = id.low;
      if (creates_per_name > 1 && s.code == KYTESTORE_ALREADY_EXISTS) {
        if (id.low || id.high) throw std::runtime_error("rejected Create returned a Blob ID");
        sample.name_taken = true;
        break;
      }
    } else if (sample.op == Op::Delete) {
      Decision<std::monostate> result;
      s = TimeStage(profile, Stage::Delete, [&] { return ms.DeleteBlob(m, routes[i], result); });
      if (s.ok() && !std::holds_alternative<std::monostate>(result)) throw std::runtime_error("Delete still pending");
    } else if (sample.op == Op::PrepareGroup) {
      PreparedChunkGroup result;
      s = TimeStage(profile, Stage::Prepare, [&] { return ms.PrepareChunkGroup(m, groups[i].prepare, result); });
      if (s.ok() && (!result.creation_tag || result.predecessor != groups[i].prepare.predecessor))
        throw std::runtime_error("wrong prepared successor");
    } else if (sample.op == Op::CommitGroup) {
      CommittedChunkGroup result;
      s = TimeStage(profile, Stage::Commit, [&] { return ms.CommitChunkGroup(m, groups[i].commit, result); });
      if (s.ok() && result.active.key != groups[i].commit.candidate) throw std::runtime_error("wrong published group");
    } else if (sample.op == Op::Read) {
      BlobReadMap map;
      const auto id = routes[i % routes.size()];
      s = TimeStage(profile, Stage::Open, [&] { return ms.OpenRead(c, id, map); });
      if (s.ok() && (!map.Valid(id) || map.info.eof != 4096 || map.blocks.size() != 1))
        throw std::runtime_error("incorrect read map");
    } else if (sample.op == Op::OpenWrite) {
      Decision<WriteView> opened;
      s = TimeStage(profile, Stage::OpenWrite,
                    [&] { return ms.OpenWrite(m, opens[i].blob, opens[i].session, opened); });
      if (s.ok()) opens[i].Check(opened);
    } else if (sample.op == Op::Close) {
      Decision<AdoptedEnd> closed;
      s = TimeStage(profile, Stage::Close, [&] { return ms.CloseWriter(m, writers[i], closed); });
      if (s.ok() && std::get<AdoptedEnd>(closed).adopted_end != 8192)
        throw std::runtime_error("incorrect published EOF");
    } else {
      if (jobs.empty()) {
        s = TimeStage(profile, Stage::Claim, [&] { return ms.ClaimWork(c, "benchmark", 1, jobs); });
        if (profile && s.ok() && jobs.empty()) ++(*profile)[static_cast<size_t>(Stage::Claim)].empty;
      }
      if (s.ok() && sample.op == Op::Poll) {
        if (!jobs.empty()) throw std::runtime_error("unexpected work in empty queue");
      } else if (s.ok() && !jobs.empty()) {
        const auto& w = jobs.front();
        if (sample.op == Op::Claim)
          tickets[i] = w;
        else
          s = TimeStage(profile, Stage::Report, [&] { return Confirm(ms, c, w); });
        sample.result = w.ticket.task_id;
        sample.group = w.target.chunk.chunk_id;
        sample.slot = w.target.replica.slot;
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

static void VerifyCreatedBlobs(Fixture& f, std::span<const Sample> samples, unsigned per_name, unsigned callers) {
  if (std::ranges::none_of(samples, [](const Sample& s) { return s.op == Op::Create; })) return;
  std::vector<uint64_t> winners((samples.size() + per_name - 1) / per_name);
  for (size_t i = 0; i < samples.size(); ++i) {
    const auto& s = samples[i];
    if (s.op != Op::Create || s.name_taken) continue;
    if (!s.result || winners[i / per_name]) throw std::runtime_error("name did not have a unique successful creator");
    winners[i / per_name] = s.result;
  }
  // Validate every winner and every rejected receipt on the peer after timing, even for long campaigns.
  std::vector<std::thread> workers;
  std::vector<std::exception_ptr> errors(std::min(8u, callers));
  std::atomic<size_t> next{0};
  for (size_t w = 0; w < errors.size(); ++w) {
    workers.emplace_back([&, w] {
      try {
        for (size_t i; (i = next.fetch_add(1)) < samples.size();) {
          const auto& s = samples[i];
          if (s.op != Op::Create) continue;
          const auto name = "create/" + std::to_string(i / per_name);
          BlobId bound, replay;
          Check(f.b->LookupBlobId(f.call, name, bound));
          if (!bound.low || bound.low != winners[i / per_name] || bound.high != f.call.cluster_id)
            throw std::runtime_error("incorrect name binding");
          const auto status =
              f.b->CreateBlob({f.call, s.create_id}, {65536, ReplicaType::Replica, name, {}, 3}, replay);
          if (s.name_taken) {
            if (status.code != KYTESTORE_ALREADY_EXISTS || replay.low || replay.high)
              throw std::runtime_error("lost durable rejection");
          } else if (!status.ok() || replay.low != bound.low || replay.high != bound.high) {
            throw std::runtime_error("Create replay changed Blob identity");
          }
        }
      } catch (...) {
        errors[w] = std::current_exception();
      }
    });
  }
  for (auto& worker : workers) worker.join();
  for (auto& err : errors)
    if (err) std::rethrow_exception(err);
}

// Time only ReportResults on three equally sized sets of replica slots. A real Group decision and physical
// proof exist for each ticket. The second set simulates an already confirmed donor with a pending ticket.
static int MeasureSealReceipts(Fixture& f, MetadataStore& store, size_t count) {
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
  uint64_t preloaded = 0;
  const unsigned creates_per_name = mode == "create_contended" ? 4 : 1;
  if (mode == "create" || mode == "create_contended") {
    const char* value = std::getenv("KYTE_BENCH_PRELOAD_CREATES");
    if (value && (!kytestore::SystemUtil::ParseUnsigned(value, preloaded) || preloaded > 1000000))
      throw std::invalid_argument("invalid Create preload size");
  }
  if (preloaded) {
    auto seed = OpenBenchStores(threads, 7);
    Fixture prior(*seed.first, *seed.second, 7);
    for (uint64_t i = 0; i < preloaded; ++i) {
      BlobId id;
      const auto name = "create/prior/" + std::to_string(i);
      Check(prior.a->CreateBlob(Request(prior.call, count + i + 1), {65536, ReplicaType::Replica, name, {}, 3}, id));
    }
  }
  auto backend = OpenBenchStores(threads, 7);
  auto& first = *backend.first;
  auto& second = *backend.second;
  Fixture f(first, second, 7);
  f.options.claim_lease_us = 300000000;
  f.options.id_batch_size = allocation.id_batch_size;
  f.options.id_low_watermark = allocation.id_low_watermark;
  constexpr unsigned kMappedGroups = 16;
  if (mode == "reclaim_groups") f.options.writer_group_window = kMappedGroups;
  if (mode == "close") f.options.writer_group_window = ServiceOptions{}.writer_group_window;
  if (mode == "work" || mode == "open_read" || mode == "mixed" || mode == "claim" || mode == "report" ||
      mode == "contracts" || mode == "work_batch")
    f.options.writer_group_window = 1;
  f.Restart();
  if (mode == "contracts") return VerifyContracts(f, second);
  if (mode == "open_write_sizes") {
    if (threads != 1 || !backend.fdb_counters) throw std::invalid_argument("size sweep requires one FDB caller");
    MeasureOpenSizes(f, first, count);
    return 0;
  }
  const bool opening = mode == "open_write" || mode == "open_write_large";
  if (opening) WriterOpenFixture::Configure(f);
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
  // Issue independent SDK ranges before the timed phase. Both adapters see the same caller IDs, including on replay.
  if (std::ranges::any_of(samples, [](const auto& s) { return s.op == Op::Create; })) {
    uint64_t fixture_issuer;
    Check(f.a->AcquireOperationIssuer(f.call, fixture_issuer));  // Fixture setup uses prefix 1.
    std::vector<uint64_t> issuers(std::min(threads, 16U));
    for (size_t i = 0; i < issuers.size(); ++i) Check((i % 2 ? f.a : f.b)->AcquireOperationIssuer(f.call, issuers[i]));
    for (size_t i = 0; i < samples.size(); ++i)
      samples[i].create_id = {issuers[i % issuers.size()], 1 + i / issuers.size()};
  }
  const size_t jobs = mode == "work_batch"                  ? count * kSealBatch
                      : mode == "claim" || mode == "report" ? count
                                                            : std::ranges::count(samples, Op::Work, &Sample::op);
  const size_t reads = std::ranges::count(samples, Op::Read, &Sample::op);
  BlobId bootstrap;
  if (!preloaded) Check(f.a->CreateBlob(f.Mut(), {65536, ReplicaType::Replica, "bootstrap", {}, 3}, bootstrap));
  std::vector<BlobId> routes;
  for (size_t n = 0; n < std::max((jobs + 2) / 3, std::min<size_t>(reads, 32)); ++n)
    routes.push_back(SeedMappedGroups(f, "seed/" + std::to_string(n), 1));
  std::vector<GroupMutation> groups;
  if (mode == "prepare_group" || mode == "commit_group" || mode == "delete") {
    for (size_t i = 0; i < count; ++i) {
      const auto name = "decision/" + std::to_string(i);
      BlobId id;
      f.SeedMutation([&](const Mutation& m) {
        return f.a->CreateBlob(m, {65536, ReplicaType::Replica, name, {}, 3}, id);
      });
      if (mode == "delete") {
        routes.push_back(id);
        continue;
      }
      SessionLease session;
      Decision<WriteView> opened;
      f.SeedMutation([&](const Mutation& m) { return f.a->CreateSession(m, name, session); });
      f.SeedMutation([&](const Mutation& m) { return f.a->OpenWrite(m, id, session.session_id, opened); });
      const auto& writer = std::get<WriteView>(opened);
      const auto& candidate = writer.candidate.value();
      WriterPosition position{writer.owner, writer.view.state.map_version, 0};
      GroupMutation sample{};
      sample.commit = {{position, {}}, candidate.plan.key, {}, f.chunks.CreateUnits(candidate)};
      if (mode == "prepare_group") {
        CommittedChunkGroup active;
        f.SeedMutation([&](const Mutation& m) { return f.a->CommitChunkGroup(m, sample.commit, active); });
        position.map_version = active.map_version;
        sample.prepare = {position, active.active.key};
      }
      groups.push_back(std::move(sample));
    }
    Check(f.b->RefreshPlacement(f.call));
  }
  std::vector<WriterProgress> writers;
  std::vector<WriterOpenFixture> opens;
  if (opening) {
    const auto groups = mode == "open_write_large" ? f.options.page_size : 1;
    for (size_t i = 0; i < count; ++i)
      opens.push_back(WriterOpenFixture::Seed(f, first, groups, "writer-map/" + std::to_string(i)));
  }
  if (mode == "close")
    for (size_t i = 0; i < count; ++i) writers.push_back(StageGroups(f, "publish/" + std::to_string(i), 2));
  std::vector<ReplicaWork> tickets;
  if (mode == "claim" || mode == "work_batch") tickets.resize(jobs);
  if (mode == "report") {
    while (tickets.size() < count) {
      std::vector<ReplicaWork> page;
      Check(f.a->ClaimWork(f.call, "fixture", std::min<size_t>(count - tickets.size(), ServiceOptions::kMaxWorkClaim),
                           page));
      if (page.empty()) throw std::runtime_error("incomplete Seal fixture");
      tickets.insert(tickets.end(), page.begin(), page.end());
    }
  }
  const auto wal_start = backend.wal_position ? backend.wal_position() : 0;
  std::atomic<size_t> next{0};
  std::barrier start(threads + 1);
  std::vector<std::thread> clients;
  std::vector<std::exception_ptr> errors(threads);
  const char* profile_path = std::getenv("KYTE_BENCH_STAGE_FILE");
  std::vector<StageProfile> profiles(profile_path ? threads : 0);
  for (unsigned w = 0; w < threads; ++w)
    clients.emplace_back([&, w] {
      auto& ms = w % 2 ? *f.b : *f.a;
      start.arrive_and_wait();
      try {
        for (size_t i; (i = next.fetch_add(1)) < count;)
          Measure(ms, f.call, routes, writers, opens, groups, tickets, i, samples[i], creates_per_name,
                  profile_path ? &profiles[w] : nullptr);
      } catch (...) {
        errors[w] = std::current_exception();
      }
    });
  const auto begin = Clock::now();
  start.arrive_and_wait();
  for (auto& client : clients) client.join();
  const double seconds = std::chrono::duration<double>(Clock::now() - begin).count();
  const auto wal_bytes = backend.wal_position ? std::to_string(backend.wal_position() - wal_start) : std::string{};
  for (auto& err : errors)
    if (err) std::rethrow_exception(err);
  if (profile_path) WriteStageProfile(profile_path, profiles, backend.fdb_counters);
  VerifyCreatedBlobs(f, samples, creates_per_name, threads);
  for (size_t i = 0; i < opens.size(); ++i) {
    Decision<WriteView> replay;
    Check(f.b->OpenWrite(Request(f.call, i), opens[i].blob, opens[i].session, replay));
    opens[i].Check(replay);
  }
  if (mode == "claim")
    for (const auto& ticket : tickets) Check(Confirm(*f.b, f.call, ticket));
  if (mode == "work_batch") {
    std::vector<uint64_t> seen;
    for (const auto& w : tickets) {
      seen.push_back(w.ticket.task_id);
      std::optional<StoreRow> row;
      Check(second.ReadOne(f.call, {Table::Group, w.target.chunk.chunk_id}, row));
      if (!row || !std::get<GroupRecord>(*row).durable.at(w.target.replica.slot))
        throw std::runtime_error("lost a batched Seal confirmation");
    }
    std::ranges::sort(seen);
    if (!seen.front() || std::adjacent_find(seen.begin(), seen.end()) != seen.end())
      throw std::runtime_error("duplicate batched Seal ticket");
  }
  // Replaying every Close must preserve both published mappings and leave exactly three pending Seals per Group.
  if (mode == "close") {
    for (size_t i = 0; i < count; ++i) {
      Decision<AdoptedEnd> replay;
      BlobReadMap map;
      const auto id = writers[i].position.owner.blob;
      Check(f.b->CloseWriter(Request(f.call, i), writers[i], replay));
      Check(f.b->OpenRead(f.call, id, map));
      if (std::get<AdoptedEnd>(replay).adopted_end != 8192 || !map.Valid(id) || map.info.eof != 8192 ||
          map.blocks.size() != 1 || map.blocks.front().groups.size() != 2)
        throw std::runtime_error("Close replay or published Group map mismatch");
    }
    size_t total = 0;
    uint32_t processed;
    do {
      Check(f.b->ProcessReplicaWork(f.call, "close-verifier", ServiceOptions::kMaxWorkClaim, processed));
      total += processed;
    } while (processed);
    if (total != count * 6) throw std::runtime_error("wrong number of physical Seals after replay");
  }
  std::cout << "workload,threads,op,count,seconds,ops_per_second,p50_us,p99_us,retries,run_wal_bytes,"
               "range_starts,range_start_p99_us,created,already_exists\n";
  for (size_t k = 0; k < kNames.size(); ++k) {
    std::vector<uint64_t> times, ids, starts;
    unsigned retries = 0;
    size_t rejected = 0;
    for (size_t i = 0; i < count; ++i) {
      const auto& s = samples[i];
      if (s.op != Op(k)) continue;
      times.push_back(s.us);
      retries += s.retries;
      const bool seal = s.op == Op::Work || s.op == Op::Claim || s.op == Op::Report;
      if (seal || (s.op == Op::Create && !s.name_taken)) ids.push_back(s.result);
      if (seal) {
        std::optional<StoreRow> row;
        Check(second.ReadOne(f.call, {Table::Group, s.group}, row));
        if (!row || !std::get<GroupRecord>(*row).durable.at(s.slot))
          throw std::runtime_error("missing durable Seal receipt");
      }
      if (s.op == Op::Create) {
        rejected += s.name_taken;
        if (!s.name_taken && (s.result - 1) % allocation.id_batch_size == 0) starts.push_back(s.us);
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
    if (Op(k) == Op::Create)
      std::cout << ',' << ids.size() << ',' << rejected;
    else
      std::cout << ",,";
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
