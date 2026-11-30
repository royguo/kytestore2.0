#include <cassert>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <set>

#include "kytestore/system_util.h"
#include "metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

static void GcOk(const Status& s) {
  if (!s.ok()) std::cerr << "GC contract: " << s.message << '\n';
  assert(s.ok());
}
void MetadataGcContract(Fixture& f, MetadataStore& store) {
  // Use the real catalog, CS evidence and physical-work paths. The same contract runs against InnoDB.
  BlobCreateOptions options{65536, ReplicaType::Replica, "gc/reused", {}, 3};
  BlobId id, live;
  const auto create = f.Mut();
  GcOk(f.a->CreateBlob(create, options, id));
  SessionLease session;
  GcOk(f.a->CreateSession(f.Mut(), "writer", session));
  Decision<WriteView> opened;
  GcOk(f.a->OpenWrite(f.Mut(), id, session.session_id, opened));
  const auto& view = std::get<WriteView>(opened);
  const auto& group = *view.candidate;
  WriterPosition pos{view.owner, view.view.state.map_version, 0};
  CommittedChunkGroup committed;
  GcOk(f.a->CommitChunkGroup(f.Mut(), {{pos, {}}, group.plan.key, {}, f.chunks.CreateUnits(group)}, committed));
  pos.map_version = committed.map_version;
  const auto proof = f.chunks.Write(committed.active, std::string(4096, 'x'));
  Decision<AdoptedEnd> end;
  GcOk(f.b->CloseWriter(f.Mut(), {pos, proof}, end));
  GcOk(f.Pump());
  GcOk(f.b->HardLinkBlob(f.Mut(), id, "gc/survives-unlink"));
  Decision<std::monostate> removed;
  GcOk(f.b->UnlinkBlob(f.Mut(), id, options.blob_name, removed));
  GcOk(f.b->CreateBlob(f.Mut(), options, live));
  assert(live.low != id.low);
  GcOk(f.b->DeleteBlob(f.Mut(), id, removed));
  GcOk(f.Pump());
  assert(f.chunks.units.empty());

  const StoreKey saved{Table::Sequence, 0, 0, "must-not-be-audited"};
  GcOk(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Put(saved, uint64_t{2});
    return {};
  }));
  GcOk(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    tx.Erase(saved);
    tx.DiscardWrites();
    tx.Erase({Table::Sequence, 0, 0, "absent"});
    return {};
  }));
  assert(!store
              .Run(f.call, true,
                   [&](Transaction& tx) -> Status {
                     tx.Erase(saved);
                     return {KYTESTORE_BUSY, "rollback test"};
                   })
              .ok());

  GcRound pass;
  auto& gc = f.a->Collector();
  auto outage = [](uint64_t, const StoreKey&, const AuditBatch&) -> Status {
    return {KYTESTORE_IO_ERROR, "sink offline"};
  };
  assert(gc.Run(f.call, "worker", outage, pass).code == KYTESTORE_IO_ERROR);
  GcOk(f.b->Collector().Run(f.call, "other", outage, pass));
  assert(!pass.examined && !pass.audited);
  std::set<std::pair<StoreKey, size_t>> delivered;
  std::map<Table, size_t> families;
  bool logical = false, physical_identity = false;
  auto sink = [&](uint64_t ns, const StoreKey& key, const AuditBatch& batch) -> Status {
    assert(ns == f.call.namespace_id && !batch.origin.empty());
    for (size_t i = 0; i < batch.events.size(); ++i) {
      if (!delivered.emplace(key, i).second) continue;
      const auto& event = batch.events[i];
      assert(event.key != saved && event.key.name != "absent");
      if (event.tombstone)
        logical |= event.key == StoreKey{Table::Blob, id.low};
      else
        ++families[event.key.table];
      if (event.key.table == Table::Work && event.subject.group == group.plan.key.chunk_id)
        physical_identity |= event.subject.target.Valid() && event.subject.uid && event.subject.task;
    }
    return {};
  };
  auto run = [&] { GcOk(gc.Run(f.call, "worker", sink, pass)); };
  for (unsigned i = 0; i < 32; ++i) run();
  // Dependency backoff is 60 seconds. Signal an additional eligible check after physical children have drained.
  GcOk(store.Run(f.call, true, [&](Transaction& tx) -> Status {
    MetadataGc::Schedule(tx, Table::Blob, id.low);
    return {};
  }));
  for (unsigned i = 0; i < 3; ++i) run();
  GcOk(store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Find({Table::Blob, id.low}) && !tx.Find({Table::Group, group.plan.key.chunk_id}));
    assert(tx.Range({Table::GcMember, id.low}, {Table::GcMember, id.low, UINT64_MAX}, 1).empty());
    assert(!tx.Find({Table::Physical, committed.active.replicas.front().unit_chunk_id}));
    assert(tx.Find(saved) && tx.Find({Table::Blob, live.low}) && tx.Find({Table::Session, session.session_id}));
    assert(tx.Range({Table::GcAuditBatch}, {Table::GcAuditBatch, UINT64_MAX}, 1).empty());
    return {};
  }));
  for (auto family : {Table::Name, Table::Alias, Table::Mapping, Table::Reclaim, Table::Group, Table::Blob,
                      Table::Physical, Table::Ready, Table::Work, Table::GcDue, Table::GcMember})
    assert(families[family]);
  assert(logical && physical_identity);
  BlobId found;
  GcOk(f.b->LookupBlobId(f.call, options.blob_name, found));
  assert(found.low == live.low);
  GcOk(f.b->CreateBlob(create, options, found));
  assert(found.low == id.low);
}

static void AuditFileRecovery() {
  std::string nonce;
  assert(SystemUtil::RandomStorageId(nonce));
  const auto file = std::filesystem::temp_directory_path() / ("kyte-ms-audit-" + nonce);
  const StoreKey batch{Table::GcAuditBatch, 11, 3, nonce};
  AuditBatch manifest{"writer", 42, false, {{{Table::Name, 0, 0, std::string("a\0b\n", 4)}, {19}}}};
  std::ofstream(file) << "interrupted record";
  GcOk(MetadataGc::AppendAuditFile(file.string(), 7, batch, manifest));
  std::ifstream stream(file);
  std::string line;
  assert(std::getline(stream, line) && line == "interrupted record");
  assert(std::getline(stream, line) && line.starts_with("event=metadata_removed ") &&
         line.find("suffix_hex=6100620a") != line.npos && line.find("part=3 entry=0") != line.npos &&
         line.find("trace_id=42") != line.npos && line.find("blob_id=19") != line.npos);
  assert(!std::getline(stream, line));
  assert(!MetadataGc::AppendAuditFile((file / "missing").string(), 7, batch, manifest).ok());
  std::filesystem::remove(file);
}
static void TruncatedLiveGroup() {
  Fixture f;
  constexpr uint64_t blob = 70, old_group = 90, replacement = 91, old_physical = 93;
  GcOk(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    BlobRecord b;
    b.state.blob = {7, blob};
    b.state.link_count = 1;
    b.state.sealed_prefix_end = 4096;
    tx.Put({Table::Blob, blob}, b);
    GroupRecord old;
    old.state = GroupState::Retired;
    old.blob = b.state.blob;
    old.chunk.plan.key.chunk_id = old_group;
    old.chunk.plan.replicas.resize(3);
    old.chunk.plan.replicas[0].unit_chunk_id = old_physical;
    old.chunk.plan.replicas[1].unit_chunk_id = old_physical;
    old.chunk.plan.replicas[2].unit_chunk_id = replacement;
    old.delete_revisions.resize(3);
    tx.Put({Table::Group, old_group}, old);
    MetadataGc::Member(tx, blob, old_group, 0);
    MetadataGc::Schedule(tx, Table::Group, old_group);
    GroupRecord live;
    live.state = GroupState::Sealed;
    live.chunk.mapped_length = 4096;
    live.blob = b.state.blob;
    live.chunk.plan.key.chunk_id = replacement;
    tx.Put({Table::Group, replacement}, live);
    tx.Put({Table::Mapping, blob, 0}, replacement);
    tx.Put({Table::Physical, old_physical}, old_group);
    tx.Put({Table::Physical, replacement}, replacement);
    return {};
  }));
  GcRound pass;
  for (unsigned i = 0; i < 8; ++i)
    GcOk(f.a->Collector().Run(
        f.call, "gc", [](auto, const auto&, const auto&) -> Status { return {}; }, pass));
  GcOk(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(!tx.Find({Table::Group, old_group}) && !tx.Find({Table::Physical, old_physical}));
    assert(tx.Required<BlobRecord>({Table::Blob, blob}).state.sealed_prefix_end == 4096);
    assert(tx.Required<uint64_t>({Table::Mapping, blob, 0}) == replacement &&
           tx.Required<uint64_t>({Table::Physical, replacement}) == replacement &&
           tx.Find({Table::Group, replacement}));
    return {};
  }));
}
void MetadataGcRecoveryAndFaults() {
  AuditFileRecovery();
  TruncatedLiveGroup();
  Fixture f;
  const uint64_t blob = 810, group = 715, session = 62;
  GcOk(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    // Leave a pending old-UID cleanup at the head of a long work list indexed by the current lifecycle.
    BlobRecord b;
    b.state.blob = {f.call.namespace_id, blob};
    b.deleted = true;
    b.last_frozen_group = group;
    tx.Put({Table::Blob, blob}, b);
    GroupRecord g;
    g.blob = b.state.blob;
    g.state = GroupState::Retired;
    g.chunk.plan.key.chunk_id = group;
    ReplicaSlot unit;
    unit.unit_chunk_id = group;
    unit.unique_id = 191;
    unit.target = {f.root.disks.front().node_id, f.root.disks.front().disk_id};
    g.chunk.plan.replicas.push_back(unit);
    g.last_decision_revision = 7;
    g.delete_revisions = {g.last_decision_revision};
    tx.Put({Table::Group, group}, g);
    MetadataGc::Member(tx, blob, group, 0);
    MetadataGc::Schedule(tx, Table::Group, group);
    MetadataGc::Schedule(tx, Table::Blob, blob);
    MetadataGc::Schedule(tx, Table::Session, session);
    for (uint64_t i = 1; i <= 24; ++i) {
      TaskRecord t;
      t.work.ticket.task_id = i;
      t.work.blob = g.blob;
      t.work.target.chunk.chunk_id = group;
      t.work.action = CleanupWork{};
      if (i == 2) {
        t.work.ticket.decision_revision = 7;
        t.work.target.replica = unit;
      }
      t.complete = i != 1;
      tx.Put({Table::Work, i}, t);
      MetadataGc::Member(tx, blob, group, i);
    }
    tx.Put({Table::Session, session}, SessionRecord{f.store.now + 100, 1, true});
    tx.Put({Table::OwnerBlob, session, blob}, blob);
    return {};
  }));
  GcRound pass;
  std::set<std::pair<StoreKey, size_t>> events;
  unsigned replayed = 0;
  const auto sink = [&](uint64_t, const StoreKey& key, const AuditBatch& batch) -> Status {
    for (size_t i = 0; i < batch.events.size(); ++i)
      if (!events.emplace(key, i).second) ++replayed;
    return {};
  };
  auto run = [&](std::string_view worker) { GcOk(f.a->Collector().Run(f.call, worker, sink, pass)); };
  run("a");
  f.Restart();
  f.store.now += MetadataGc::kLeaseUs + 1;
  for (int i = 0; i < 25; ++i) {
    ++f.store.now;
    run("b");
  }
  GcOk(f.a->Maintain(f.call, 16));
  GcOk(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    assert(tx.Range({Table::Work}, {Table::Work, UINT64_MAX}, 32).size() == 2);
    assert(!tx.Required<TaskRecord>({Table::Work, 2}).complete);
    assert(tx.Find({Table::Work, 1}) && tx.Find({Table::Group, group}) && tx.Find({Table::Blob, blob}));
    assert(tx.Find({Table::Session, session}));
    return {};
  }));
  GcOk(f.Pump());
  GcOk(f.store.Run(f.call, true, [&](Transaction& tx) -> Status {
    assert(tx.Required<GroupRecord>({Table::Group, group}).delete_revisions[0] == 0);
    auto t = tx.Required<TaskRecord>({Table::Work, 1});
    t.complete = true;
    tx.Put({Table::Work, 1}, t);
    tx.Erase({Table::OwnerBlob, session, blob});
    return {};
  }));
  // A failed acknowledgement transaction after durable file delivery repeats the identical event ID.
  auto lost = [&](uint64_t ns, const StoreKey& key, const AuditBatch& batch) -> Status {
    auto result = sink(ns, key, batch);
    f.faults.Once("ms.store.before_commit", KYTESTORE_UNAVAILABLE);
    return result;
  };
  assert(f.a->Collector().Run(f.call, "b", lost, pass).code == KYTESTORE_UNAVAILABLE);
  for (int i = 0; i < 7; ++i) {
    f.store.now += MetadataGc::kDeferredUs + 1;
    run("b");
  }
  assert(replayed);
  GcOk(f.store.Run(f.call, false, [&](Transaction& tx) -> Status {
    for (auto table :
         {Table::Work, Table::Group, Table::GcMember, Table::Blob, Table::Session, Table::GcDue, Table::GcAuditBatch})
      assert(tx.Range({table}, {table, UINT64_MAX, UINT64_MAX}, 1).empty());
    return {};
  }));
}
}  // namespace kytestore::tests::metaserver_service
