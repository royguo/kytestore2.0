#include <algorithm>

#include "kyte/meta/blob_validation.h"
#include "kyte/meta/frozen_quorum.h"
#include "kyte/meta/service.h"

namespace kyte::meta {
// Use database time and a bounded expiry index scan. Mark the session closed before walking its owned Blobs.
// Persist the continuation when the scan fills its budget so another MS can finish the same session.
void Service::ExpireSessions(Transaction& tx, uint32_t limit) {
  const auto now = tx.NowMicros();
  const auto expired = tx.Range({Table::SessionExpiry}, {Table::SessionExpiry, now, UINT64_MAX}, limit);
  if (expired.empty()) return;
  const auto per_session = std::max<size_t>(1, limit / expired.size());
  for (const auto& [key, row] : expired) {
    const auto id = key.index;
    const auto* current = tx.Get<SessionRecord>({Table::Session, id});
    // A queued expiry entry can outlive its session. Discard it so later sessions can progress.
    if (!current) {
      tx.Erase(key);
      continue;
    }
    auto session = *current;
    tx.Erase(key);
    if (!session.closed) {
      if (session.expires != key.owner || session.expires > now) continue;
      session.closed = true;
      tx.Put({Table::Session, id}, session);
    }
    const auto after = std::get<uint64_t>(row);
    if (after == UINT64_MAX) {
      MetadataGc::Schedule(tx, Table::Session, id, session.expires);
      continue;
    }
    auto owners = tx.Range({Table::OwnerBlob, id, after + 1}, {Table::OwnerBlob, id, UINT64_MAX}, per_session);
    for (const auto& [owner, value] : owners) {
      auto blob = tx.Required<BlobRecord>({Table::Blob, owner.index});
      // A pending Sync rechecks its owner's lease when it finishes.
      if (blob.owner == id && !blob.pending) BeginFence(tx, blob);
    }
    if (owners.size() == per_session)
      tx.Put({Table::SessionExpiry, now, id}, owners.back().first.index);
    else
      MetadataGc::Schedule(tx, Table::Session, id, session.expires);
  }
}

uint64_t Service::RetryAt(uint64_t now, uint64_t id, uint32_t failures, uint64_t initial_us, uint64_t cap) {
  const uint64_t delay = std::min(cap, initial_us << std::min(failures, 16U));
  const uint64_t jitter = (id * 11400714819323198485ULL + failures) % (1 + delay / 2);
  return now + std::min(UINT64_MAX - now, delay / 2 + jitter + 1);
}

void Service::RecheckFence(Transaction& tx, const GroupRecord& g, size_t i, uint64_t redo_end, bool backoff) {
  auto id = g.fence_tasks.at(i);
  auto task = tx.Required<TaskRecord>({Table::Work, id});
  auto& fence = std::get<FenceWork>(task.work.action);
  if (!task.complete && fence.redo_end == redo_end) return;
  if (!task.complete) tx.Erase({Table::Ready, task.expires, id});
  fence.redo_end = redo_end;
  // Keep the frozen receipt while its ticket sleeps. An inspection can restore
  // this voter before the retry; a different redo cut is checked by its offset.
  task.complete = false;
  ++task.work.ticket.claim_generation;
  const auto now = tx.NowMicros();
  task.last_error = backoff ? KYTESTORE_CONFLICT : KYTESTORE_OK;
  task.expires = backoff ? RetryAt(now, id, task.failures, 1'000'000) : now;
  if (backoff && task.failures < 32) ++task.failures;
  tx.Put({Table::Ready, task.expires, id}, id);
  tx.Put({Table::Work, id}, std::move(task));
}

bool Service::RecoverUaw(Transaction& tx, GroupRecord& g) {
  const auto& p = g.chunk.plan;
  const auto k = p.ec.data_units, m = p.ec.parity_units;
  const size_t formal = k + m;
  if (!BlobValidation::ValidEc(p.ec) || p.packet_bytes != p.ec.stripe_size_bytes / k ||
      p.replicas.size() != formal + m || !g.chunk.uaw || g.chunk.uaw->units.size() != p.replicas.size())
    throw StoreFailure{{KYTESTORE_CORRUPTION, "invalid committed UAW group"}};
  auto decision = FrozenQuorum::Uaw(g);
  if (decision.step == FrozenTailPlan::Step::Previous) g.previous_redo_end = decision.redo_end;
  if (decision.probe_slots) {
    for (size_t i = formal; i < g.fences.size(); ++i)
      if (decision.probe_slots & (UINT64_C(1) << i)) RecheckFence(tx, g, i, decision.redo_end, false);
    Save(tx, g);
  }
  if (decision.step == FrozenTailPlan::Step::Wait || decision.step == FrozenTailPlan::Step::Previous) return false;
  const auto& tail = decision.proof;
  if (decision.step == FrozenTailPlan::Step::Verify) {
    bool schedule = !g.verify_task;
    if (g.verify_task) {
      const auto& task = tx.Required<TaskRecord>({Table::Work, g.verify_task});
      const auto& verify = std::get<VerifyTailWork>(task.work.action);
      const bool covered =
          g.verified_tail && FrozenQuorum::CoversTail(p, *tail, decision.eligible & g.verified_tail->matching);
      schedule = verify.cut != *tail ||
                 ((task.failures || task.complete) && (decision.eligible & ~verify.sources) && !covered);
      if (!schedule && !covered) return false;
    }
    if (schedule) {
      g.verified_tail.reset();
      g.verify_task =
          Enqueue(tx, g, p.replicas.front(), VerifyTailWork{p, *tail, decision.eligible}, g.freeze_operation_id);
      Save(tx, g);
      return false;
    }
    decision.eligible &= g.verified_tail->matching;
  } else {
    g.verified_tail.reset();
  }
  auto& progress = *g.chunk.uaw;
  g.chunk.eligible_slots = decision.eligible;
  progress.protected_length = g.confirmed = decision.end;
  progress.parity_prefix = decision.prefix;
  progress.redo_window_start = tail ? tail->redo_start : decision.redo_end;
  progress.tail_digest = tail ? tail->digest : Digest{};
  if (tail) progress.version = tail->version;
  for (size_t i = 0; i < progress.units.size(); ++i) {
    auto& unit = progress.units[i];
    unit.unit.unique_id = p.replicas[i].unique_id;
    unit.valid_end = i < k ? decision.DataEnd(p, i) : i < formal ? decision.prefix / k : decision.redo_end;
    if (i >= formal && tail) {
      unit.tail_digest = tail->digest;
      unit.version = tail->version;
    }
  }
  return true;
}
}  // namespace kyte::meta
