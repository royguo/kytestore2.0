#include "kyte/meta/service.h"

#include <algorithm>
#include <stdexcept>

#include "kyte/protocol/uaw_redo.h"

namespace kyte::meta {
unsigned ServiceOptions::PhysicalDepth() const noexcept {
#ifdef KYTE_META_PHOTON
  return physical_max_inflight;
#else
  return std::min(physical_max_inflight, 32U);
#endif
}
bool ServiceOptions::Valid() const {
  return grant_placement.Valid() && writer_group_window <= GroupGrant::kMaxWindow && physical_max_inflight &&
         physical_max_inflight <= kMaxPhysicalInflight && physical_claim_workers &&
         physical_claim_workers <= GroupClaimPolicy::kBuckets && session_lease_us && claim_lease_us && unit_capacity &&
         unit_capacity <= UINT64_MAX / ReadMapInfo::kMaxSlots &&
         (!enable_uaw || redo_capacity > protocol::UawRedo::kBytes) && missing_chunk_grace_us && page_size &&
         page_size <= 256 && id_batch_size && id_low_watermark < id_batch_size && placement_refresh_us &&
         placement_refresh_us <= kMaxPlacementRefreshUs && creation_probe_max_attempts;
}
Service::Service(uint64_t namespace_id, MetadataStore& store, root::Membership& roots, ChunkControlClient& chunks,
                 ServiceOptions options)
    : store_(store),
      gc_(store),
      roots_(roots),
      chunks_(chunks),
      executor_(chunks),
      namespace_id_(namespace_id),
      options_(options),
      placement_(roots, options.placement_refresh_us),
      ids_(store, namespace_id, options.id_batch_size, options.id_low_watermark) {}

Status Service::ValidateCall(const Call& call) const {
  if (!namespace_id_ || !options_.Valid()) return {KYTESTORE_INVALID_ARGUMENT, "invalid service options"};
  if (call.namespace_id != namespace_id_)
    return {KYTESTORE_NAMESPACE_MISMATCH, "metadata request belongs to another namespace"};
  if (!call.timeout_us) return {KYTESTORE_DEADLINE_EXCEEDED, "expired call budget"};
  return {};
}
Status Service::StoreResult(const Call& call, Status status) {
  if (call.reply_hint && (status.code == KYTESTORE_BUSY || status.code == KYTESTORE_UNAVAILABLE ||
                          status.code == KYTESTORE_OUTCOME_UNKNOWN))
    call.reply_hint->scope = control::FailureScope::Dependency;
  return status;
}
Status Service::Transact(const Call& call, Access access, const std::function<Status(Transaction&)>& fn) {
  if (auto invalid = ValidateCall(call); !invalid.ok()) return invalid;
  try {
    Status status;
    if (access == Access::WriterPublication)
      status = store_.RunWriterPublication(call, fn);
    else if (access == Access::UnitReceipts)
      status = store_.RunUnitReceipts(call, fn);
    else if (access == Access::CatalogMaintenance)
      status = store_.RunCatalogMaintenance(call, fn);
    else if (access == Access::WorkResult)
      status = store_.RunWorkResult(call, fn);
    else if (access == Access::ClaimWork)
      status = store_.RunWorkClaim(call, fn);
    else if (access == Access::ReadMap)
      status = store_.ReadMapSnapshot(call, fn);
    else
      status = store_.Run(call, access == Access::Write, fn);
    return StoreResult(call, std::move(status));
  } catch (const StoreFailure& error) {
    return error.status;
  } catch (const std::bad_alloc&) {
    return {KYTESTORE_OUT_OF_MEMORY, "metadata transaction allocation failed"};
  } catch (const std::overflow_error& e) {
    return {KYTESTORE_METADATA_LIMIT_EXCEEDED, e.what()};
  }
}
StoreKey Service::OpKey(uint64_t scope, OperationId id) {
  return {Table::Operation, scope, id.high, std::to_string(id.low)};
}
// Check the persistent decision by operation ID and argument digest. When a preflight is needed it runs
// outside the write transaction. Check replay again inside the transaction before recording effects and result.
Status Service::ChangeState(const Mutation& m, MutationMethod method, uint64_t scope, const Arguments& args,
                            Change& out, const Action& action, const Before& before, const ReadInputs& inputs,
                            WriterGuard guard) {
  if (!m.operation_id.high && !m.operation_id.low) return {KYTESTORE_INVALID_ARGUMENT, "missing operation ID"};
  const auto key = OpKey(scope, m.operation_id);
  const auto digest = args.Hash();
  bool replayed = false;
  Status decision;
  auto replay = [&](Transaction& tx) -> Status {
    const auto* record = tx.Get<OperationRecord>(key);
    if (!record) return {};
    if (auto check = record->CheckReplay(method, digest); !check.ok()) return check;
    if (const auto* result = std::get_if<CompletedOperation>(&record->state)) {
      replayed = true;
      decision = result->status;
      out.value = result->value;
      if (auto* lease = std::get_if<SessionLease>(&out.value)) {
        const auto* session = tx.Get<SessionRecord>({Table::Session, lease->session_id});
        lease->remaining_lease_us =
            session && !session->closed && session->expires > tx.NowMicros() ? session->expires - tx.NowMicros() : 0;
      }
    } else if (method == MutationMethod::RenameBlob && std::holds_alternative<Pending>(record->state)) {
      // Both names already moved at commit. A later publication may even have reused the source.
      // Only the displaced writer's fence can finish this receipt.
      replayed = true;
      decision = {};
      out.pending = true;
    }
    return {};
  };
  const auto eligible = [&](Transaction& tx) {
    const auto* blob = tx.Get<BlobRecord>({Table::Blob, scope});
    return blob && guard(tx, *blob);
  };
  if (before) {
    // Placement is advisory. Recheck eligibility under the Blob lock after external discovery.
    auto s = Transact(m.call, guard ? Access::ReadMap : Access::Read, [&](Transaction& tx) {
      auto result = replay(tx);
      if (result.ok() && !replayed && inputs) result = inputs(tx);
      if (result.ok() && !replayed && guard && !eligible(tx)) guard = nullptr;
      return result;
    });
    if (!s.ok()) return s;
    if (replayed) {
      if (m.call.reply_hint) m.call.reply_hint->execution = control::Execution::OperationDecided;
      return decision;
    }
    s = before();
    if (!s.ok()) return s;
  }
  // A declined publication must roll back before the serializable path can replay a receipt, fence a writer
  // or record a business rejection. SQL, authority and ambiguous commit failures go back to the caller.
  // Session creation owns a newly allocated ID. Closing an existing Session locks it before checking
  // any Blob owners. Both can use the same operation reservation and row locks as a writer publication.
  // Replays and business rejections still fall back to the serializable decision path.
  bool optimistic = guard || method == MutationMethod::CreateSession || method == MutationMethod::CloseSession;
  bool declined = false;
  const auto decline = [&]() -> Status {
    declined = true;
    return {KYTESTORE_BUSY, "writer needs the serializable decision path"};
  };
  auto apply = [&](Transaction& tx) -> Status {
    out = {};  // Discard unpublished outputs, including Close hints, on a transaction retry.
    replayed = false;
    OperationRecord record{method, digest, Pending{1000}};
    const bool publishes_groups = method == MutationMethod::OpenWrite || method == MutationMethod::PrepareChunkGroup ||
                                  method == MutationMethod::CommitChunkGroup ||
                                  method == MutationMethod::RefillGroups || method == MutationMethod::CloseWriter;
    // Reserving a fresh operation avoids a predicate dependency on unrelated writers inserting receipts.
    const bool claimed = (optimistic || publishes_groups) && tx.InsertIfAbsent(key, record);
    if (optimistic && (!claimed || (guard && !eligible(tx)))) return decline();
    if (!claimed) {
      auto result = replay(tx);
      if (!result.ok() || replayed) return result;
    }
    decision = action(tx, out);
    if (optimistic && (!decision.ok() || out.pending)) return decline();
    if (!decision.ok()) {
      // A definitive business rejection can be replayed even after names or mappings change.
      switch (decision.code) {
        case KYTESTORE_ALREADY_EXISTS:
        case KYTESTORE_NOT_FOUND:
        case KYTESTORE_INVALID_ARGUMENT:
        case KYTESTORE_CONFLICT:
        case KYTESTORE_OUT_OF_RANGE:
        case KYTESTORE_UNSUPPORTED:
          tx.DiscardWrites();
          out = {};
          break;
        default:
          return decision;
      }
    }
    if (!out.pending) record.state = CompletedOperation{decision, out.value};
    if (claimed && !decision.ok()) {
      // Rolling back the business writes can release our newly inserted receipt. Reclaim the key
      // with the final rejection, or honor the competing decision that acquired it in between.
      if (tx.InsertIfAbsent(key, record)) return {};
      auto check = replay(tx);
      if (!check.ok() || replayed) return check;
      return {KYTESTORE_BUSY, "competing request has a pending group operation"};
    }
    tx.Put(key, std::move(record));
    if (out.pending && scope) {
      auto* current = tx.Get<BlobRecord>({Table::Blob, out.fence_blob ? out.fence_blob : scope});
      if (current && current->pending == key) {
        auto b = *current;
        FinishPending(tx, b);
        if (!b.pending) {
          out.pending = false;
          return replay(tx);
        }
      }
    }
    return {};
  };
  auto call = m.call;
  if (optimistic) {
    const v2::local::IoDeadline deadline(call.timeout_us);
    call.reply_hint = nullptr;  // An internal rollback must not set the caller's failure scope.
    auto s = Transact(call, Access::WriterPublication, apply);
    if (!declined || s.code != KYTESTORE_BUSY) {
      if (s.ok() && m.call.reply_hint) m.call.reply_hint->execution = control::Execution::OperationDecided;
      return StoreResult(m.call, std::move(s));
    }
    optimistic = false;
    call = m.call;
    call.timeout_us = deadline.Remaining();
  }
  auto s = Transact(call, Access::Write, apply);
  if (s.ok() && !out.pending && m.call.reply_hint) m.call.reply_hint->execution = control::Execution::OperationDecided;
  return s.ok() ? decision : s;
}
Status Service::QueryOperation(const Call& c, const OperationQuery& q, OperationState& out) {
  out = OperationNotRecorded{};
  if ((!q.operation_id.high && !q.operation_id.low) || q.method == MutationMethod::Unknown ||
      (q.blob && (q.blob->high != namespace_id_ || !q.blob->low)))
    return {KYTESTORE_INVALID_ARGUMENT, "invalid operation query"};
  OperationState result;
  auto s = Transact(c, Access::Read, [&](Transaction& tx) -> Status {
    const auto* record = tx.Get<OperationRecord>(OpKey(q.blob ? q.blob->low : 0, q.operation_id));
    if (!record) return {};
    if (auto check = record->CheckReplay(q.method, q.arguments_digest); !check.ok()) return check;
    result = record->state;
    return {};
  });
  if (s.ok()) out = std::move(result);
  return s;
}
Status Service::Load(Transaction& tx, BlobId id, BlobRecord& b) const {
  if (id.high != namespace_id_ || !id.low) return {KYTESTORE_INVALID_ARGUMENT, "invalid BlobId"};
  auto* row = tx.Get<BlobRecord>({Table::Blob, id.low});
  if (!row || row->deleted) return {KYTESTORE_NOT_FOUND, "blob does not exist"};
  b = *row;
  return {};
}
void Service::Save(Transaction& tx, const BlobRecord& b) { tx.Put({Table::Blob, b.state.blob.low}, b); }
void Service::Save(Transaction& tx, const GroupRecord& g) { tx.Put({Table::Group, g.chunk.plan.key.chunk_id}, g); }
GroupRecord Service::Group(Transaction& tx, uint64_t id) { return tx.Required<GroupRecord>({Table::Group, id}); }
bool Service::Live(Transaction& tx, uint64_t id) {
  auto* s = tx.Get<SessionRecord>({Table::Session, id});
  return s && !s->closed && s->expires > tx.NowMicros();
}
Status Service::CreateSession(const Mutation& m, std::string_view instance, SessionLease& out) {
  return Decide(m, MutationMethod::CreateSession, 0, Arguments().Add(instance), out,
                [&](Transaction& tx, Change& change) -> Status {
                  if (instance.empty()) return {KYTESTORE_INVALID_ARGUMENT, "empty client instance"};
                  const auto session = ids_.TakeInTransaction(tx, IdKind::Session);
                  if (options_.session_lease_us > UINT64_MAX - tx.NowMicros())
                    return {KYTESTORE_INVALID_ARGUMENT, "lease overflow"};
                  const auto expires = tx.NowMicros() + options_.session_lease_us;
                  tx.Put({Table::Session, session}, SessionRecord{expires});
                  tx.Put({Table::SessionExpiry, expires, session}, uint64_t{0});
                  change.value = SessionLease{namespace_id_, session, 0, options_.session_lease_us};
                  return {};
                });
}
Status Service::RenewSession(const Call& c, BlobId blob, uint64_t id, uint64_t sn, SessionLease& out) {
  out = {};
  SessionLease lease;
  auto s = Transact(c, Access::Write, [&](Transaction& tx) -> Status {
    if (!sn) return {KYTESTORE_INVALID_ARGUMENT, "zero renewal sequence"};
    // Serialize the grant with final name removal. Another Blob can continue using the same session.
    if (blob.high != namespace_id_ || !blob.low) return {KYTESTORE_INVALID_ARGUMENT, "invalid BlobId"};
    const auto* owner = tx.Get<BlobRecord>({Table::Blob, blob.low});
    if (!owner || owner->deleted) return {KYTESTORE_NOT_FOUND, "blob does not exist"};
    if (owner->private_writer && owner->owner == id && (owner->pending || owner->recovering))
      return {KYTESTORE_CONFLICT, "private writer is being fenced"};
    if (!Live(tx, id)) return {KYTESTORE_NOT_FOUND, "inactive session"};
    auto record = tx.Required<SessionRecord>({Table::Session, id});
    if (sn < record.renew_sn) return {KYTESTORE_CONFLICT, "stale renewal sequence"};
    if (sn > record.renew_sn) {
      if (options_.session_lease_us > UINT64_MAX - tx.NowMicros())
        return {KYTESTORE_INVALID_ARGUMENT, "lease overflow"};
      const StoreKey previous{Table::SessionExpiry, record.expires, id};
      record.renew_sn = sn;
      record.expires = tx.NowMicros() + options_.session_lease_us;
      tx.Put({Table::Session, id}, record);
      tx.RescheduleCatalog(previous, {Table::SessionExpiry, record.expires, id}, 0);
    }
    lease = {namespace_id_, id, sn, record.expires - tx.NowMicros()};
    return {};
  });
  if (s.ok()) out = lease;
  return s;
}
void Service::EndSession(Transaction& tx, uint64_t id, const SessionRecord& session) {
  if (session.closed || tx.CloseIdleSession(id, session)) return;
  auto closed = session;
  closed.closed = true;
  tx.Put({Table::Session, id}, closed);
  tx.RescheduleCatalog({Table::SessionExpiry, closed.expires, id}, {Table::SessionExpiry, tx.NowMicros(), id}, 0);
}
Status Service::CloseSession(const Mutation& m, uint64_t id) {
  std::monostate ignored;
  return Decide(m, MutationMethod::CloseSession, 0, Arguments().Add(id), ignored,
                [&](Transaction& tx, Change&) -> Status {
                  const auto* session = tx.Get<SessionRecord>({Table::Session, id});
                  if (!session) return {KYTESTORE_NOT_FOUND, "unknown session"};
                  EndSession(tx, id, *session);
                  return {};
                });
}
}  // namespace kyte::meta
