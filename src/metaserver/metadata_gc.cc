#include "kyte/meta/metadata_gc.h"

#include <algorithm>
#include <chrono>

#include "kyte/meta/record_format.h"

namespace kyte::meta {
static const StoreKey kLeaseKey{Table::GcState};
static uint64_t After(uint64_t now, uint64_t delay) { return now + std::min(UINT64_MAX - now, delay); }
static StoreKey Due(Table type, uint64_t id, uint64_t at) {
  return {Table::GcDue, at, id, std::string(1, static_cast<char>(type))};
}
std::chrono::milliseconds MetadataGc::NextDelay(std::chrono::microseconds elapsed) {
  return std::max(std::chrono::milliseconds(50), std::chrono::ceil<std::chrono::milliseconds>(9 * elapsed));
}
StoreKey MetadataGc::MemberKey(uint64_t blob, uint64_t group, uint64_t task) {
  StoreKey key{Table::GcMember, blob, group};
  RecordFormat::Ordered(key.name, task);
  return key;
}
void MetadataGc::Member(Transaction& tx, uint64_t blob, uint64_t group, uint64_t task) {
  tx.Put(MemberKey(blob, group, task), task);
}
void MetadataGc::Schedule(Transaction& tx, Table object, uint64_t id, uint64_t earliest) {
  tx.Put(Due(object, id, std::max(earliest, tx.NowMicros())), uint64_t{0});
}
bool MetadataGc::Authorized(const GcStateRecord& held, const GcStateRecord& current, uint64_t now) {
  return held.worker == current.worker && held.generation == current.generation && current.expires_us > now;
}
MetadataGc::Result MetadataGc::SweepGroup(Transaction& tx, uint64_t id, uint64_t& cursor) {
  const auto* g = tx.Get<GroupRecord>({Table::Group, id});
  if (!g) return Result::Done;
  if (g->state != GroupState::Retired || g->chunk.plan.key.chunk_id != id) RecordFormat::Invalid();
  if (g->delete_revisions.size() != g->chunk.plan.replicas.size() ||
      g->chunk.plan.replicas.size() > ReadMapInfo::kMaxSlots || g->verify_task || !g->fence_tasks.empty() ||
      !g->incidents.empty())
    RecordFormat::Invalid();
  const uint64_t blob = g->blob.low;
  const auto& b = tx.Required<BlobRecord>({Table::Blob, blob});
  const auto anchor = MemberKey(blob, id, 0);
  if (!tx.Find(anchor)) RecordFormat::Invalid();
  if (b.active == id || b.prepared == id) return Result::Blocked;
  const auto* mapping = tx.Get<uint64_t>({Table::Mapping, blob, g->chunk.plan.blob_start});
  if (mapping && *mapping == id) return Result::Blocked;
  const auto end = MemberKey(blob, id, UINT64_MAX);
  const auto first = MemberKey(blob, id, 1);
  auto members = cursor == UINT64_MAX ? StorePage{} : tx.Range(MemberKey(blob, id, cursor + 1), end, kTaskPage);
  size_t visited = 0;
  for (const auto& [member, row] : members) {
    if (visited++ && tx.ReadBytes() >= kBodyBudget) return Result::More;
    const auto task_id = std::get<uint64_t>(row);
    if (!task_id || member != MemberKey(blob, id, task_id)) RecordFormat::Invalid();
    cursor = task_id;
    const StoreKey ticket{Table::Work, task_id};
    const auto& t = tx.Required<TaskRecord>(ticket);
    const auto& w = t.work;
    if (w.blob.low != blob || w.target.chunk.chunk_id != id || w.ticket.task_id != task_id) RecordFormat::Invalid();
    if (!t.complete || tx.Find({Table::Ready, t.expires, task_id})) continue;
    const auto& unit = w.target.replica;
    // A cleanup may have finished while the group was sealed. Its revision still excluded the old
    // binding at that point. Recheck that exact UID through the physical worker after retirement.
    if (std::holds_alternative<CleanupWork>(w.action) && unit.slot < g->delete_revisions.size() &&
        unit.slot < g->chunk.plan.replicas.size() && w.ticket.decision_revision &&
        g->delete_revisions[unit.slot] == w.ticket.decision_revision) {
      const auto& bound = g->chunk.plan.replicas[unit.slot];
      if (bound.unit_chunk_id == unit.unit_chunk_id && bound.unique_id == unit.unique_id &&
          bound.target == unit.target) {
        auto again = t;
        again.complete = false;
        again.expires = tx.NowMicros();
        tx.Put({Table::Ready, again.expires, task_id}, task_id);
        tx.Put(ticket, std::move(again));
        continue;
      }
    }
    AuditIdentity who{blob, id, task_id, unit.unique_id, w.ticket.decision_revision, unit.target};
    tx.Erase(ticket, who);
    tx.Erase(member, std::move(who));
  }
  if (members.size() == kTaskPage) return Result::More;
  cursor = 0;
  if (!tx.Range(first, end, 1).empty() ||
      std::ranges::any_of(g->delete_revisions, [](auto revision) { return revision != 0; }))
    return Result::Blocked;
  if (b.last_frozen_group == id) {
    if (!b.deleted || b.pending) return Result::Blocked;
    auto removed = b;
    removed.last_frozen_group = 0;
    tx.Put({Table::Blob, blob}, std::move(removed));
  }
  for (const auto& unit : g->chunk.plan.replicas) {
    const StoreKey physical{Table::Physical, unit.unit_chunk_id};
    const auto* owner = tx.Get<uint64_t>(physical);
    if (owner && *owner == id) tx.Erase(physical, {blob, id, 0, unit.unique_id, 0, unit.target});
  }
  tx.Erase(anchor, {blob, id});
  tx.Erase({Table::Group, id}, {blob, id});
  return Result::Done;
}
MetadataGc::Result MetadataGc::Sweep(Transaction& tx, Table type, uint64_t id, uint64_t& cursor) {
  const StoreKey key{type, id};
  if (type == Table::Group) return SweepGroup(tx, id, cursor);
  if (type == Table::Session) {
    const auto* session = tx.Get<SessionRecord>(key);
    if (!session) return Result::Done;
    if (!session->closed) RecordFormat::Invalid();
    if (tx.NowMicros() < session->expires ||
        !tx.Range({Table::OwnerBlob, id}, {Table::OwnerBlob, id, UINT64_MAX}, 1).empty())
      return Result::Blocked;
    tx.Erase(key);
  } else if (type == Table::Blob) {
    const auto* b = tx.Get<BlobRecord>(key);
    if (!b) return Result::Done;
    if (!b->deleted || b->state.link_count) RecordFormat::Invalid();
    if (b->owner || b->active || b->prepared || b->pending || b->last_frozen_group || b->recovering ||
        tx.Find({Table::Reclaim, id}) || tx.Find({Table::RemovalLease, id}) ||
        !tx.Range({Table::Alias, id}, {Table::Alias, id, 1}, 1).empty() ||
        !tx.Range({Table::Mapping, id}, {Table::Mapping, id, UINT64_MAX}, 1).empty() ||
        !tx.Range({Table::GcMember, id}, MemberKey(id, UINT64_MAX, UINT64_MAX), 1).empty())
      return Result::Blocked;
    tx.Erase(key, {id});
  } else
    RecordFormat::Invalid();
  return Result::Done;
}
Status MetadataGc::Relay(const Call& c, const GcStateRecord& held, const Sink& sink, GcRound& round) {
  std::vector<StoreKey> keys;
  auto s = store_.Background(c, false, [&](Transaction& tx) -> Status {
    keys = tx.Keys({Table::GcAuditBatch}, {Table::GcAuditBatch, UINT64_MAX, UINT64_MAX}, kAuditPage);
    return {};
  });
  if (!s.ok()) return s;
  audit_depth_.store(keys.size(), std::memory_order_relaxed);
  if (keys.empty()) return {};
  std::vector<StoreKey> written;
  uint32_t count = 0;
  for (const auto& key : keys) {
    AuditBatch batch;
    s = store_.Background(c, false, [&](Transaction& tx) -> Status {
      if (const auto* row = tx.Get<AuditBatch>(key)) batch = *row;
      return {};
    });
    if (!s.ok()) return s;
    if (batch.events.empty()) continue;
    s = sink(c.namespace_id, key, batch);
    if (!s.ok()) return s;
    written.push_back(key);
    count += batch.events.size();
  }
  s = store_.Background(c, true, [&](Transaction& tx) -> Status {
    if (!Authorized(held, tx.Required<GcStateRecord>(kLeaseKey), tx.NowMicros()))
      return {KYTESTORE_BUSY, "MS GC lease changed during audit delivery"};
    for (const auto& key : written) tx.Erase(key);
    return {};
  });
  if (s.ok()) round.audited = count;
  round.busy = keys.size() == kAuditPage;
  return s;
}
Status MetadataGc::Run(const Call& c, std::string_view worker, const Sink& sink, GcRound& round) {
  round = {};
  if (worker.empty() || !sink || !c.timeout_us) return {KYTESTORE_INVALID_ARGUMENT, "invalid MS GC round"};
  const auto start = std::chrono::steady_clock::now();
  GcStateRecord held;
  auto execute = [&]() -> Status {
    auto s = store_.Background(c, true, [&](Transaction& tx) -> Status {
      if (const auto* existing = tx.Get<GcStateRecord>(kLeaseKey)) held = *existing;
      const auto now = tx.NowMicros();
      if (held.worker != worker && held.expires_us > now) return {};
      if (held.worker != worker || now >= held.expires_us) {
        if (held.generation == UINT64_MAX) RecordFormat::Invalid();
        ++held.generation;
      }
      if (held.worker == worker && held.expires_us > After(now, kLeaseUs / 2)) return {};
      held.worker = worker;
      held.expires_us = After(now, kLeaseUs);
      tx.Put(kLeaseKey, held);
      return {};
    });
    if (!s.ok() || held.worker != worker) return s;
    s = Relay(c, held, sink, round);
    if (!s.ok() || round.busy) return s;  // Drain audit pressure before producing more deletion events.
    std::vector<StoreKey> keys;
    s = store_.Background(c, false, [&](Transaction& tx) -> Status {
      const auto now = tx.NowMicros();
      keys = tx.Keys({Table::GcDue}, Due(Table::Group, UINT64_MAX, now), kCandidatePage);
      oldest_due_age_us_.store(keys.empty() ? 0 : now - keys.front().owner, std::memory_order_relaxed);
      return {};
    });
    if (!s.ok()) return s;
    round.busy = keys.size() == kCandidatePage;
    for (const auto& key : keys) {
      if (round.examined && std::chrono::steady_clock::now() - start >= kSliceBudget) {
        round.busy = true;
        break;
      }
      Result result = Result::Done;
      bool visited = false, owns_lease = false;
      s = store_.Background(c, true, [&](Transaction& tx) -> Status {
        if (!Authorized(held, tx.Required<GcStateRecord>(kLeaseKey), tx.NowMicros()))
          return {KYTESTORE_BUSY, "MS GC lease changed"};
        owns_lease = true;
        const auto* value = tx.Get<uint64_t>(key);
        if (!value) return {};
        if (key.name.size() != 1 || !key.index) RecordFormat::Invalid();
        const Table type = static_cast<Table>(key.name.front());
        auto cursor = *value;
        result = Sweep(tx, type, key.index, cursor);
        tx.Erase(key);
        if (result != Result::Done) {
          const auto next = After(tx.NowMicros(), result == Result::More ? 1 : kDeferredUs);
          tx.Put(Due(type, key.index, next), cursor);
        }
        visited = true;
        return {};
      });
      if (s.code == KYTESTORE_BUSY && owns_lease) {
        ++round.examined;
        ++round.contended;
        round.busy = true;
        continue;
      }
      if (!s.ok()) return s;
      if (visited) {
        ++round.examined;
        if (result == Result::Done)
          ++round.collected;
        else
          ++round.deferred;
        round.busy = true;  // A committed erasure also leaves an audit batch to deliver.
      }
    }
    return {};
  };
  Status s;
  try {
    s = execute();
  } catch (const StoreFailure& e) {
    s = e.status;
  } catch (const std::bad_alloc&) {
    s = {KYTESTORE_OUT_OF_MEMORY, "MS GC allocation failed"};
  } catch (const std::exception& e) {
    s = {KYTESTORE_INTERNAL, e.what()};
  }
  collected_ += round.collected;
  deferred_ += round.deferred;
  contended_ += round.contended;
  delivered_ += round.audited;
  if (!s.ok()) ++failed_;
  elapsed_us_ +=
      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start).count();
  return s;
}
void MetadataGc::Metrics(protocol::OpenMetricsCounters& out) const {
  out.Gauge("kytestore_metaserver_metadata_gc_oldest_due_age_microseconds", oldest_due_age_us_.load());
  out.Gauge("kytestore_metaserver_metadata_gc_audit_backlog_lower_bound", audit_depth_.load());
  out.Family("kytestore_metaserver_metadata_gc_candidates");
  out.Sample(collected_.load(), {{"result", "collected"}});
  out.Sample(deferred_.load(), {{"result", "deferred"}});
  out.Sample(contended_.load(), {{"result", "contended"}});
  out.Family("kytestore_metaserver_metadata_gc_errors");
  out.Sample(failed_.load());
  out.Family("kytestore_metaserver_metadata_gc_audit_events");
  out.Sample(delivered_.load());
  out.Family("kytestore_metaserver_metadata_gc_elapsed_microseconds");
  out.Sample(elapsed_us_.load());
}
}  // namespace kyte::meta
