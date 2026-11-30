#include <cassert>

#include "kyte/meta/group_grant_policy.h"
#include "metaserver_fixture.h"

namespace kytestore::tests::metaserver_service {
using namespace meta_fixture;

static void AdaptiveGrantSizing() {
  constexpr uint64_t unit = UINT64_C(64) << 20;
  const auto limit = ServiceOptions{}.writer_group_window;
  BlobState b;
  b.replica_type = ReplicaType::Replica;
  b.replica_count = 3;
  b.capacity_bytes = UINT64_C(128) << 30;
  assert(GroupGrantPolicy::Plan(b, 0, 0, unit, limit).placements == 64);
  assert(GroupGrantPolicy::Plan(b, 1, 0, unit, limit).placements == 1);
  assert(GroupGrantPolicy::Plan(b, unit + 1, unit, unit, limit).placements == 1);
  assert(GroupGrantPolicy::Plan(b, unit, unit, unit, limit).placements == 64);
  assert(GroupGrantPolicy::Plan(b, UINT64_MAX, b.capacity_bytes - 1, unit, limit).placements == 1);
  b.first_valid_offset = 5 * unit;
  assert(GroupGrantPolicy::Plan(b, 2 * unit, 6 * unit, unit, limit).placements == 1);
  assert(GroupGrantPolicy::Plan(b, 0, b.CapacityEnd(), unit, limit).placements == 0);
  b.replica_count = 64;
  assert(GroupGrantPolicy::Plan(b, 0, b.first_valid_offset, unit, limit).placements == 4);
  b.replica_count = 0;
  for (auto type : {ReplicaType::EcAw, ReplicaType::EcUaw}) {
    b.replica_type = type;
    b.ec = {4, 2, 512 << 10};
    assert(GroupGrantPolicy::Plan(b, 0, b.first_valid_offset, unit, limit).placements == 16);
    const auto large = GroupGrantPolicy::Plan(b, UINT64_C(20) << 30, b.first_valid_offset, unit, limit);
    assert(large.groups == 80 && large.placements == 16);
    assert(GroupGrantPolicy::Plan(b, 300U << 20, b.first_valid_offset, unit, limit).placements == 2);
    assert(GroupGrantPolicy::PayloadBytes(b, unit + 4096) == 4 * unit);
    b.ec = {8, 3, 512 << 10};
    assert(GroupGrantPolicy::Plan(b, 0, b.first_valid_offset, unit, limit).placements == 8);
  }
}

static void AdaptiveGrantReplayAndCleanup() {
  Fixture f;
  f.options.writer_group_window = ServiceOptions{}.writer_group_window;
  f.Restart();
  BlobId id, replay;
  BlobCreateOptions options{2U << 20, ReplicaType::Replica, "adaptive", {}, 3, 1};
  auto create = f.Mut();
  assert(f.a->CreateBlob(create, options, id).ok());
  ++options.expected_blob_size_bytes;
  assert(f.b->CreateBlob(create, options, replay).code == KYTESTORE_CONFLICT);
  --options.expected_blob_size_bytes;
  assert(f.b->CreateBlob(create, options, replay).ok() && replay.low == id.low);
  SessionLease session;
  Decision<WriteView> open;
  assert(f.a->CreateSession(f.Mut(), "owner", session).ok());
  assert(f.b->OpenWrite(f.Mut(), id, session.session_id, open).ok());
  auto view = std::get<WriteView>(open);
  assert(view.grant && view.grant->groups.size() == 1 && f.chunks.units.empty());
  WriterProgress writer{{view.owner, view.view.state.map_version, 0}};
  writer.unpublished.emplace();
  auto consume = [&](const PreparedChunkGroup& g) {
    f.chunks.CreateUnits(g);
    writer.unpublished->completed.push_back(f.chunks.Write(g.plan, "x"));
    ++writer.unpublished->started;
  };
  const auto& first = view.grant->groups.front();
  consume(first);
  const auto refill = f.Mut();
  GroupGrant next;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->RefillGroups(refill, writer, first.plan.key, next).code == KYTESTORE_OUTCOME_UNKNOWN);
  f.Restart();
  assert(f.b->RefillGroups(refill, writer, first.plan.key, next).ok() && next.groups.size() == 64);
  assert(f.chunks.units.size() == 3);
  writer.unpublished.emplace();
  for (const auto& g : next.groups) consume(g);
  GroupGrant unused;
  // A bad receipt in the second SQL page must roll back the whole refill, including its first page.
  ++writer.unpublished->completed[16].key.index;
  assert(f.b->RefillGroups(f.Mut(), writer, next.groups.back().plan.key, unused).code == KYTESTORE_CONFLICT);
  --writer.unpublished->completed[16].key.index;
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(b.staged == 1 && b.staged_end == 1 && b.reserved_chunk_ids.remaining == 64);
                    assert(!tx.Required<GroupRecord>({Table::Group, next.groups.front().plan.key.chunk_id}).confirmed);
                    return {};
                  })
             .ok());
  assert(f.b->RefillGroups(f.Mut(), writer, next.groups.back().plan.key, unused).ok() && unused.groups.size() == 64);
  const auto ready = f.chunks.units.size();
  writer.unpublished.emplace();
  Decision<AdoptedEnd> closed;
  assert(f.a->CloseWriter(f.Mut(), writer, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == 65);
  assert(f.chunks.units.size() == ready);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(b.expected_blob_size_bytes == 1 && !b.staged && !b.staged_end && b.grants.empty() &&
                           !b.reserved_chunk_ids.remaining);
                    for (const auto& g : unused.groups) assert(!tx.Find({Table::Group, g.plan.key.chunk_id}));
                    return {};
                  })
             .ok());
}

static void PublishGroupBatch(bool has_staged_prefix) {
  constexpr size_t window = 16;
  Fixture f;
  f.options.writer_group_window = window;
  f.Restart();
  BlobId id;
  assert(
      f.a->CreateBlob(f.Mut(), {2U << 20, ReplicaType::Replica, "batch", {}, 3, has_staged_prefix ? 1U : 0U}, id).ok());
  SessionLease lease;
  Decision<WriteView> open;
  assert(f.a->CreateSession(f.Mut(), "writer", lease).ok());
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, open).ok());
  auto& view = std::get<WriteView>(open);
  GroupGrant grant = *view.grant;
  WriterProgress w{{view.owner, view.view.state.map_version, 0}};
  w.unpublished.emplace();
  if (has_staged_prefix) {
    assert(grant.groups.size() == 1);
    const auto first = grant.groups.front();
    f.chunks.CreateUnits(first);
    w.unpublished->started = 1;
    w.unpublished->completed.push_back(f.chunks.Write(first.plan, "a"));
    assert(f.a->RefillGroups(f.Mut(), w, first.plan.key, grant).ok());
    w.unpublished.emplace();
  }
  assert(grant.groups.size() == window);
  for (const auto& group : grant.groups) {
    f.chunks.CreateUnits(group);
    w.unpublished->completed.push_back(f.chunks.Write(group.plan, "b"));
  }
  w.tail = std::move(w.unpublished->completed.back());
  w.unpublished->completed.pop_back();
  w.unpublished->started = window;
  const size_t end = window + has_staged_prefix;
  Decision<DurableEnd> synced;
  Decision<AdoptedEnd> closed;
  if (has_staged_prefix) {
    // The last receipt falls in the second SQL page. Rejecting it must also roll back the first page's Seal work.
    ++w.tail->key.index;
    assert(f.a->SyncWriter(f.Mut(), w, end, 7, synced).code == KYTESTORE_CONFLICT);
    --w.tail->key.index;
    assert(f.store
               .Run(f.call, false,
                    [&](Transaction& tx) -> Status {
                      const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                      assert(b.staged == 1 && b.staged_end == 1 && b.state.sealed_prefix_end == 0);
                      assert(tx.Keys({Table::Mapping, id.low}, {Table::Mapping, id.low, UINT64_MAX}, 1).empty());
                      assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, 1).empty());
                      assert(tx.Required<GroupRecord>({Table::Group, b.grants.front()}).state == GroupState::Prepared);
                      return {};
                    })
               .ok());
  }
  const auto op = f.Mut();
  const auto reads = f.store.group_read_batches.load();
  const auto writes = f.store.group_save_batches.load();
  if (has_staged_prefix) {
    assert(f.b->SyncWriter(op, w, end, 7, synced).ok() && std::get<DurableEnd>(synced).synced_end == end);
  } else {
    f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
    assert(f.a->CloseWriter(op, w, closed).code == KYTESTORE_OUTCOME_UNKNOWN);
    assert(f.b->CloseWriter(op, w, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == end);
  }
  const size_t batches = has_staged_prefix ? 2 : 1;
  assert(f.store.group_read_batches == reads + batches && f.store.group_save_batches == writes + batches);
  BlobReadMap map;
  assert(f.b->OpenRead(f.call, id, map).ok() && map.Valid(id) && map.info.eof == end);
  assert(
      f.store
          .Run(f.call, false,
               [&](Transaction& tx) -> Status {
                 assert(tx.Keys({Table::Mapping, id.low}, {Table::Mapping, id.low, UINT64_MAX}, end + 1).size() == end);
                 assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, end * 3 + 1).size() == end * 3);
                 return {};
               })
          .ok());
}

static void LargeHintReservesNumbersAcrossFailover() {
  constexpr uint64_t gib = UINT64_C(1) << 30;
  Fixture f;
  f.options.unit_capacity = 64U << 20;
  f.options.writer_group_window = ServiceOptions{}.writer_group_window;
  f.Restart();
  BlobId id;
  assert(f.a->CreateBlob(f.Mut(), {32 * gib, ReplicaType::EcUaw, "reserved-ids", {4, 2, 512U << 10}, 0, 20 * gib}, id)
             .ok());
  SessionLease lease;
  Decision<WriteView> decision;
  assert(f.a->CreateSession(f.Mut(), "writer", lease).ok());
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, decision).ok());
  const auto& view = std::get<WriteView>(decision);
  assert(view.grant && view.grant->groups.size() == 16 && f.chunks.units.empty());
  const auto stride = 1 + view.grant->groups.front().plan.replicas.size();
  uint64_t reserved_first = 0;
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& range = tx.Required<BlobRecord>({Table::Blob, id.low}).reserved_chunk_ids;
                    assert(range.remaining == 64 * stride);
                    reserved_first = range.last - range.remaining + 1;
                    assert(!tx.Find({Table::Group, reserved_first}) && !tx.Find({Table::Physical, reserved_first + 1}));
                    return {};
                  })
             .ok());
  WriterProgress writer{{view.owner, view.view.state.map_version, 0}};
  writer.unpublished.emplace();
  for (const auto& g : view.grant->groups) {
    f.chunks.CreateUnits(g);
    writer.unpublished->completed.push_back(f.chunks.Write(g.plan, "x"));
    ++writer.unpublished->started;
  }
  f.Restart();
  GroupGrant next;
  assert(f.b->RefillGroups(f.Mut(), writer, view.grant->groups.back().plan.key, next).ok());
  assert(next.groups.size() == 16 && next.groups.front().plan.key.chunk_id == reserved_first);
  writer.unpublished.emplace();
  Decision<AdoptedEnd> closed;
  assert(f.a->CloseWriter(f.Mut(), writer, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == 16);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(!b.reserved_chunk_ids.remaining && b.grants.empty());
                    assert(!tx.Find({Table::Group, reserved_first}) && !tx.Find({Table::Physical, reserved_first + 1}));
                    return {};
                  })
             .ok());
}

static void OpenWithoutSparePlacement() {
  Fixture f;
  auto id = f.SeedSealedGroup("private-no-spares");
  auto disks = std::move(f.root.disks);
  f.options.writer_group_window = 4;
  f.Restart();
  SessionLease lease;
  assert(f.a->CreateSession(f.Mut(), "reader-writer", lease).ok());
  Decision<WriteView> decision;
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, decision).ok());
  const auto& view = std::get<WriteView>(decision);
  assert(view.append_offset == 4096 && view.grant && view.grant->groups.empty());
  WriterProgress w{{view.owner, view.view.state.map_version, 4096}};
  w.unpublished.emplace();
  GroupGrant next;
  assert(f.a->RefillGroups(f.Mut(), w, {}, next).code == KYTESTORE_UNAVAILABLE);
  f.root.disks = std::move(disks);
  f.Restart();
  assert(f.b->RefillGroups(f.Mut(), w, {}, next).ok() && !next.groups.empty());
}

static void PrivateTakeover() {
  Fixture f;
  f.options.writer_group_window = 2;
  f.Restart();
  BlobId id;
  assert(f.a->CreateBlob(f.Mut(), {1U << 20, ReplicaType::Replica, "private-takeover", {}, 3}, id).ok());
  SessionLease lease;
  assert(f.a->CreateSession(f.Mut(), "lost", lease).ok());
  Decision<WriteView> decision;
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, decision).ok());
  const auto& view = std::get<WriteView>(decision);
  const auto old_map_version = view.view.state.map_version;
  WriterProgress w{{view.owner, old_map_version, 0}};
  w.unpublished.emplace();
  for (const auto& plan : view.grant->groups) {
    f.chunks.CreateUnits(plan);
    w.unpublished->completed.push_back(f.chunks.Write(plan.plan, "A"));
    ++w.unpublished->started;
  }
  GroupGrant next;
  assert(f.a->RefillGroups(f.Mut(), w, view.grant->groups.back().plan.key, next).ok());
  const auto& grants = next.groups;
  for (size_t i = 0; i < 2; ++i) {
    f.chunks.CreateUnits(grants[i]);
    f.chunks.Write(grants[i].plan, i ? "tail" : "prefix");
  }
  // A missing target has no UID recorded at MS. Keep it out of the read map and adopt both acknowledged groups.
  const auto& lost = grants[1].plan.replicas.back();
  f.chunks.offline_disks.insert(lost.target.disk_id);
  f.store.now += f.options.session_lease_us + 1;
  auto targets = std::move(f.root.disks);
  f.Restart();
  SessionLease successor;
  assert(f.b->CreateSession(f.Mut(), "next", successor).ok());
  assert(f.b->OpenWrite(f.Mut(), id, successor.session_id, decision).ok() && std::holds_alternative<Pending>(decision));
  BlobReadMap recovering;
  assert(f.a->OpenRead(f.call, id, recovering).ok() && recovering.Valid(id));
  assert(recovering.info.eof == 2 && recovering.info.map_version > old_map_version);
  f.root.disks = std::move(targets);
  bool closed = false;
  for (unsigned round = 0; round < 100 && !closed; ++round) {
    f.Pump();
    f.store.now += 25000;
    assert(f.store
               .Run(f.call, false,
                    [&](Transaction& tx) -> Status {
                      closed = !tx.Required<BlobRecord>({Table::Blob, id.low}).owner;
                      return {};
                    })
               .ok());
  }
  assert(closed);
  BlobReadMap map;
  assert(f.b->OpenRead(f.call, id, map).ok() && map.Valid(id) && map.info.eof == 12);
  const auto& block = map.blocks.back();
  assert(block.groups.size() == 4);
  assert(!(block.groups.back().eligible_slots & (UINT64_C(1) << lost.slot)));
  assert(!block.unique_ids[9 + lost.slot]);
}

static void UncertainClosePublishesConfirmedPredecessors() {
  Fixture f;
  f.options.writer_group_window = 2;
  f.Restart();
  BlobId id;
  assert(f.a->CreateBlob(f.Mut(), {1U << 20, ReplicaType::Replica, "uncertain-private-tail", {}, 3}, id).ok());
  SessionLease lease;
  Decision<WriteView> opened;
  assert(f.a->CreateSession(f.Mut(), "writer", lease).ok());
  assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, opened).ok());
  const auto& view = std::get<WriteView>(opened);
  const auto& grants = view.grant->groups;
  assert(grants.size() == 2);
  for (const auto& grant : grants) f.chunks.CreateUnits(grant);
  WriterProgress w{{view.owner, view.view.state.map_version, 0}};
  w.unpublished.emplace();
  w.unpublished->started = 2;
  w.unpublished->completed.push_back(f.chunks.Write(grants[0].plan, "A"));
  w.tail = f.chunks.Write(grants[1].plan, "B");
  // All disks accepted "CD" after the last confirmed byte, but its Append reply was lost.
  f.chunks.Write(grants[1].plan, "BCD", 2);
  w.outcome_unknown = true;
  const auto close = f.Mut();
  Decision<AdoptedEnd> result;
  assert(f.a->CloseWriter(close, w, result).ok() && std::holds_alternative<Pending>(result));
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(b.state.sealed_prefix_end == 1 && b.state.map_version == view.view.state.map_version + 1);
                    assert(b.recovering && b.active == grants[1].plan.key.chunk_id);
                    assert(tx.Required<GroupRecord>({Table::Group, b.active}).confirmed == 1);
                    assert(!tx.Find({Table::Mapping, id.low, 1}));
                    return {};
                  })
             .ok());
  f.Restart();
  // The private Create lease must expire before its final disk observations become authoritative.
  f.store.now += f.options.session_lease_us + 1;
  for (unsigned i = 0; i < 64 && std::holds_alternative<Pending>(result); ++i) {
    assert(f.Pump().ok());
    assert(f.b->CloseWriter(close, w, result).ok());
  }
  assert(std::get<AdoptedEnd>(result).adopted_end == 4);
  BlobReadMap map;
  assert(f.a->OpenRead(f.call, id, map).ok() && map.Valid(id) && map.info.eof == 4);
}

static void WriterCloseRecovery(bool lost_reply) {
  Fixture f;
  f.options.writer_group_window = 1;
  f.Restart();
  BlobId id, other;
  SessionLease owner;
  assert(f.a->CreateBlob(f.Mut(), {1024, ReplicaType::Replica, "closing", {}, 3}, id).ok());
  assert(f.a->CreateSession(f.Mut(), "writer", owner).ok());
  Decision<WriteView> opened;
  if (!lost_reply) {
    assert(f.a->CreateBlob(f.Mut(), {1024, ReplicaType::Replica, "shared", {}, 3}, other).ok());
    assert(f.a->OpenWrite(f.Mut(), other, owner.session_id, opened).ok());
  }
  assert(f.a->OpenWrite(f.Mut(), id, owner.session_id, opened).ok());
  const auto& view = std::get<WriteView>(opened);
  const auto& g = view.grant->groups.front();
  f.chunks.CreateUnits(g);
  WriterProgress writer{{view.owner, view.view.state.map_version, 0}};
  writer.unpublished.emplace().started = 1;
  writer.tail = f.chunks.Write(g.plan, "ready");
  const auto op = f.Mut();
  WriterCloseReply reply;
  if (lost_reply) f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  auto status = f.a->CloseHandle(op, writer, reply);
  assert(status.code == (lost_reply ? KYTESTORE_OUTCOME_UNKNOWN : KYTESTORE_OK));
  f.Restart();
  WriterCloseReply replay;
  assert(f.b->CloseHandle(op, writer, replay).ok() && std::get<AdoptedEnd>(replay.decision).adopted_end == 5);
  assert(replay.seals.empty());
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    assert(tx.Required<SessionRecord>({Table::Session, owner.session_id}).closed == lost_reply);
                    return {};
                  })
             .ok());
  if (!lost_reply) {
    assert(reply.seals.size() == 3);
    auto& a = reply.seals.front();
    auto disk = f.root.SessionFor(a.target);
    auto stale = disk;
    ++stale.session_id;
    assert(f.b->ConfirmDiskSeals(f.call, stale, {&a.seal, 1}).code == KYTESTORE_CONFLICT);
    auto wrong = a.seal;
    ++wrong.uid;
    assert(f.b->ConfirmDiskSeals(f.call, disk, {&wrong, 1}).ok());
    assert(f.b->ConfirmDiskSeals(f.call, f.root.SessionFor(reply.seals[1].target), {&a.seal, 1}).ok());
    assert(f.store
               .Run(f.call, false,
                    [&](Transaction& tx) -> Status {
                      assert(!tx.Required<TaskRecord>({Table::Work, a.seal.task}).complete);
                      return {};
                    })
               .ok());
    const kytestore::protocol::DiskSeal both[] = {wrong, a.seal, a.seal};
    assert(f.b->ConfirmDiskSeals(f.call, disk, both).ok());
    assert(f.a->ConfirmDiskSeals(f.call, disk, both).ok());
  }
  std::vector<ReplicaWork> pending;
  assert(f.a->ClaimWork(f.call, "worker", 64, pending).ok() && pending.empty());
  f.ExpireClaims();
  assert(f.b->ClaimWork(f.call, "worker", 64, pending).ok() && pending.size() == (lost_reply ? 3 : 2));
  for (const auto& job : pending) assert(job.ticket.claim_generation == 2);
  f.ExpireClaims();
  assert(f.Pump().ok());
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& stored = tx.Required<GroupRecord>({Table::Group, g.plan.key.chunk_id});
                    assert(std::ranges::all_of(stored.durable, [](bool done) { return done; }));
                    return {};
                  })
             .ok());
}

void PrivateGroupContract() {
  WriterCloseRecovery(false);
  WriterCloseRecovery(true);
  AdaptiveGrantSizing();
  AdaptiveGrantReplayAndCleanup();
  PublishGroupBatch(false);
  PublishGroupBatch(true);
  LargeHintReservesNumbersAcrossFailover();
  OpenWithoutSparePlacement();
  PrivateTakeover();
  UncertainClosePublishesConfirmedPredecessors();
  Fixture f;
  f.options.writer_group_window = 4;
  f.Restart();
  BlobId id;
  assert(f.a->CreateBlob(f.Mut(), {1024U * 1024, ReplicaType::Replica, "private-contract", {}, 3}, id).ok());
  SessionLease lease;
  assert(f.a->CreateSession(f.Mut(), "owner", lease).ok());
  auto open = [&] {
    Decision<WriteView> decision;
    assert(f.a->OpenWrite(f.Mut(), id, lease.session_id, decision).ok());
    return std::get<WriteView>(decision);
  };
  auto view = open();
  assert(view.grant && view.grant->groups.size() == 4 && !view.candidate);
  WriterProgress writer{{view.owner, view.view.state.map_version, 0}};
  writer.unpublished.emplace();
  Decision<AdoptedEnd> closed;
  const auto close = f.Mut();
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->CloseWriter(close, writer, closed).code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.b->CloseWriter(close, writer, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == 0);
  auto first = view.grant->groups.front().plan.key;
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, 1).empty());
                    for (const auto& g : view.grant->groups) {
                      assert(!tx.Find({Table::Group, g.plan.key.chunk_id}));
                      for (const auto& slot : g.plan.replicas) assert(!tx.Find({Table::Physical, slot.unit_chunk_id}));
                    }
                    return {};
                  })
             .ok());
  view = open();
  assert(view.grant->groups.front().plan.key.chunk_id > first.chunk_id);
  writer = {{view.owner, view.view.state.map_version, 0}};
  writer.unpublished.emplace();
  const auto& grants = view.grant->groups;
  writer.unpublished->started = 4;
  for (const auto& candidate : grants) {
    f.chunks.CreateUnits(candidate);
    writer.unpublished->completed.push_back(f.chunks.Write(candidate.plan, "payload"));
  }
  // The missing flush vote rejects Sync after it has tentatively built the map and Seal tickets.
  // Rolling back that decision must leave all four groups private and eligible for a later valid refill.
  Decision<DurableEnd> durable;
  assert(f.a->SyncWriter(f.Mut(), writer, 28, 3, durable).code == KYTESTORE_CONFLICT);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(!b.staged && !b.state.sealed_prefix_end && b.grants.size() == 4);
                    assert(tx.Keys({Table::Work}, {Table::Work, UINT64_MAX}, 1).empty());
                    for (const auto& g : grants) {
                      const auto& row = tx.Required<GroupRecord>({Table::Group, g.plan.key.chunk_id});
                      assert(row.state == GroupState::Prepared && !row.confirmed);
                      assert(!tx.Find({Table::Physical, g.plan.key.chunk_id}));
                    }
                    return {};
                  })
             .ok());
  GroupGrant more;
  const auto refill = f.Mut();
  const auto cursor = grants.back().plan.key;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->RefillGroups(refill, writer, cursor, more).code == KYTESTORE_OUTCOME_UNKNOWN);
  f.Restart();
  assert(f.b->RefillGroups(refill, writer, cursor, more).ok() && more.groups.size() == 4);
  const auto old = writer;
  writer.unpublished.emplace();
  BlobState stat;
  assert(f.a->StatBlob(f.call, id, stat).ok() && !stat.open_tail && !stat.sealed_prefix_end);
  // A substituted identity and a replay with a different dispatch watermark cannot publish the staged prefix.
  auto invalid = writer;
  invalid.unpublished->started = 1;
  invalid.tail = old.unpublished->completed.front();
  assert(f.a->CloseWriter(f.Mut(), invalid, closed).code == KYTESTORE_CONFLICT);
  f.chunks.CreateUnits(more.groups.front());
  writer.unpublished->started = 1;
  const auto closing = f.Mut();
  assert(f.a->CloseWriter(closing, writer, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == 28);
  writer.unpublished->started = 0;
  assert(f.b->CloseWriter(closing, writer, closed).code == KYTESTORE_CONFLICT);
  assert(f.store
             .Run(f.call, false,
                  [&](Transaction& tx) -> Status {
                    const auto& b = tx.Required<BlobRecord>({Table::Blob, id.low});
                    assert(!b.private_writer && b.grants.empty() && !b.owner);
                    assert(tx.Required<GroupRecord>({Table::Group, more.groups.front().plan.key.chunk_id}).state ==
                           GroupState::Retired);
                    for (size_t i = 1; i < more.groups.size(); ++i)
                      assert(!tx.Find({Table::Group, more.groups[i].plan.key.chunk_id}));
                    return {};
                  })
             .ok());
  view = open();
  writer = {{view.owner, view.view.state.map_version, view.view.state.sealed_prefix_end}};
  writer.unpublished.emplace();
  const auto& failed = view.grant->groups.front();
  const auto replace = f.Mut();
  const PrepareChunkGroupRequest request{writer.position, failed.predecessor, failed.plan.key, 1, true};
  PreparedChunkGroup replacement;
  f.faults.Once("ms.store.after_commit", KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.a->PrepareChunkGroup(replace, request, replacement).code == KYTESTORE_OUTCOME_UNKNOWN);
  assert(f.b->PrepareChunkGroup(replace, request, replacement).ok());
  assert(replacement.plan.key != failed.plan.key && replacement.creation_tag != failed.creation_tag);
  assert(replacement.plan.key.index == failed.plan.key.index);
  PreparedChunkGroup rejected;
  assert(f.a->PrepareChunkGroup(f.Mut(), request, rejected).code == KYTESTORE_CONFLICT);
  const PreparedChunkGroup* succeeded[] = {&replacement, &view.grant->groups[1]};
  for (const auto* candidate : succeeded) {
    f.chunks.CreateUnits(*candidate);
    writer.unpublished->completed.push_back(f.chunks.Write(candidate->plan, "correct"));
    ++writer.unpublished->started;
  }
  assert(f.b->CloseWriter(f.Mut(), writer, closed).ok() && std::get<AdoptedEnd>(closed).adopted_end == 42);
}
}  // namespace kytestore::tests::metaserver_service
