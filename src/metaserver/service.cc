#include "kyte/meta/service.h"
#include "kyte/protocol/uaw_redo.h"
#include <algorithm>
#include <stdexcept>

namespace kyte::meta {
bool ServiceOptions::Valid() const {
  return session_lease_us && claim_lease_us && unit_capacity && unit_capacity <= UINT64_MAX / ReadMapInfo::kMaxSlots && (!enable_uaw || redo_capacity > protocol::UawRedo::kBytes) &&
         missing_chunk_grace_us && page_size && page_size <= 256 && placement_refresh_us && placement_refresh_us <= kMaxPlacementRefreshUs;
}
Service::Service(uint64_t namespace_id, MetadataStore& store, root::Membership& roots, ChunkControlClient& chunks, ServiceOptions options)
    : store_(store), roots_(roots), chunks_(chunks), namespace_id_(namespace_id), options_(options),
      placement_(roots, options.placement_refresh_us) {}

Status Service::Transact(const Call& call, bool write, const std::function<Status(Transaction&)>& fn) {
  if (!namespace_id_ || !options_.Valid()) return {KYTESTORE_INVALID_ARGUMENT, "invalid service options"};
  if (call.namespace_id != namespace_id_)
    return {KYTESTORE_NAMESPACE_MISMATCH, "metadata request belongs to another namespace"};
  if (!call.timeout_us)
    return {KYTESTORE_DEADLINE_EXCEEDED, "expired call budget"};
  try {
    auto status = store_.Run(call, write, fn);
    if (call.reply_hint && (status.code == KYTESTORE_BUSY || status.code == KYTESTORE_UNAVAILABLE ||
                            status.code == KYTESTORE_OUTCOME_UNKNOWN))
      call.reply_hint->scope = control::FailureScope::Dependency;
    return status;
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
uint64_t Service::Next(Transaction& tx, std::string_view name) {
  StoreKey key{Table::Sequence, 0, 0, std::string(name)};
  auto* old = tx.Get<uint64_t>(key);
  if (old && *old == UINT64_MAX)
    throw std::overflow_error("metadata sequence exhausted");
  const uint64_t value = old ? *old + 1 : 1;
  tx.Put(std::move(key), value);
  return value;
}
Status Service::ChangeState(const Mutation& m, MutationMethod method, uint64_t scope, const Arguments& args,
                            Change& out, const Action& action, const Before& before) {
  if (!m.operation_id.high && !m.operation_id.low)
    return {KYTESTORE_INVALID_ARGUMENT, "missing operation ID"};
  const auto key = OpKey(scope, m.operation_id);
  const auto digest = args.Hash();
  bool completed = false;
  Status decision;
  auto replay = [&](Transaction& tx) -> Status {
    const auto* record = tx.Get<OperationRecord>(key);
    if (!record)
      return {};
    if (record->method != method || record->arguments != digest)
      return {KYTESTORE_CONFLICT, "operation ID already has different arguments"};
    if (const auto* result = std::get_if<CompletedOperation>(&record->state)) {
      completed = true;
      decision = result->status;
      out.value = result->value;
      if (auto* lease = std::get_if<SessionLease>(&out.value)) {
        const auto* session = tx.Get<SessionRecord>({Table::Session, lease->session_id});
        lease->remaining_lease_us = session && !session->closed && session->expires > tx.NowMicros()
                                        ? session->expires - tx.NowMicros()
                                        : 0;
      }
    }
    return {};
  };
  if (before) {
    auto s = Transact(m.call, false, replay);
    if (!s.ok()) return s;
    if (completed) {
      if (m.call.reply_hint) m.call.reply_hint->execution = control::Execution::OperationDecided;
      return decision;
    }
    s = before();
    if (!s.ok())
      return s;
  }
  auto s = Transact(
      m.call, true,
      [&](Transaction& tx) -> Status {
        auto result = replay(tx);
        if (!result.ok() || completed)
          return result;
        decision = action(tx, out);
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
        OperationRecord record{method, digest, Pending{1000}};
        if (!out.pending)
          record.state = CompletedOperation{decision, out.value};
        tx.Put(key, std::move(record));
        if (out.pending && scope) {
          auto* current = tx.Get<BlobRecord>({Table::Blob, scope});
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
      });
  if (s.ok() && !out.pending && m.call.reply_hint)
    m.call.reply_hint->execution = control::Execution::OperationDecided;
  return s.ok() ? decision : s;
}
Status Service::QueryOperation(const Call& c, const OperationQuery& q, OperationState& out) {
  out = OperationNotRecorded{};
  if ((!q.operation_id.high && !q.operation_id.low) || q.method == MutationMethod::Unknown ||
      (q.blob && (q.blob->high != namespace_id_ || !q.blob->low)))
    return {KYTESTORE_INVALID_ARGUMENT, "invalid operation query"};
  OperationState result;
  auto s = Transact(
      c, false,
      [&](Transaction& tx) -> Status {
        const auto* record = tx.Get<OperationRecord>(OpKey(q.blob ? q.blob->low : 0, q.operation_id));
        if (!record)
          return {};
        if (record->method != q.method || record->arguments != q.arguments_digest)
          return {KYTESTORE_CONFLICT, "operation arguments do not match"};
        result = record->state;
        return {};
      });
  if (s.ok())
    out = std::move(result);
  return s;
}
Status Service::Load(Transaction& tx, BlobId id, BlobRecord& b) const {
  if (id.high != namespace_id_ || !id.low)
    return {KYTESTORE_INVALID_ARGUMENT, "invalid BlobId"};
  auto* row = tx.Get<BlobRecord>({Table::Blob, id.low});
  if (!row || row->deleted)
    return {KYTESTORE_NOT_FOUND, "blob does not exist"};
  b = *row;
  return {};
}
void Service::Save(Transaction& tx, const BlobRecord& b) {
  tx.Put({Table::Blob, b.state.blob.low}, b);
}
void Service::Save(Transaction& tx, const GroupRecord& g) {
  tx.Put({Table::Group, g.chunk.plan.key.chunk_id}, g);
}
GroupRecord Service::Group(Transaction& tx, uint64_t id) {
  return tx.Required<GroupRecord>({Table::Group, id});
}
bool Service::Live(Transaction& tx, uint64_t id) {
  auto* s = tx.Get<SessionRecord>({Table::Session, id});
  return s && !s->closed && s->expires > tx.NowMicros();
}
Status Service::CreateSession(const Mutation& m, std::string_view instance, SessionLease& out) {
  return Decide(m, MutationMethod::CreateSession, 0, Arguments().Add(instance), out,
                [&](Transaction& tx, Change& change) -> Status {
                  if (instance.empty())
                    return {KYTESTORE_INVALID_ARGUMENT, "empty client instance"};
                  const auto session = Next(tx, "session");
                  if (options_.session_lease_us > UINT64_MAX - tx.NowMicros())
                    return {KYTESTORE_INVALID_ARGUMENT, "lease overflow"};
                  const auto expires = tx.NowMicros() + options_.session_lease_us;
                  tx.Put({Table::Session, session}, SessionRecord{expires});
                  tx.Put({Table::SessionExpiry, expires, session}, uint64_t{0});
                  change.value = SessionLease{namespace_id_, session, 0, options_.session_lease_us};
                  return {};
                });
}
Status Service::RenewSession(const Call& c, uint64_t id, uint64_t sn, SessionLease& out) {
  out = {};
  SessionLease lease;
  auto s = Transact(c, true, [&](Transaction& tx) -> Status {
    if (!sn)
      return {KYTESTORE_INVALID_ARGUMENT, "zero renewal sequence"};
    if (!Live(tx, id))
      return {KYTESTORE_NOT_FOUND, "inactive session"};
    auto record = tx.Required<SessionRecord>({Table::Session, id});
    if (sn < record.renew_sn)
      return {KYTESTORE_CONFLICT, "stale renewal sequence"};
    if (sn > record.renew_sn) {
      if (options_.session_lease_us > UINT64_MAX - tx.NowMicros())
        return {KYTESTORE_INVALID_ARGUMENT, "lease overflow"};
      tx.Erase({Table::SessionExpiry, record.expires, id});
      record.renew_sn = sn;
      record.expires = tx.NowMicros() + options_.session_lease_us;
      tx.Put({Table::Session, id}, record);
      tx.Put({Table::SessionExpiry, record.expires, id}, uint64_t{0});
    }
    lease = {namespace_id_, id, sn, record.expires - tx.NowMicros()};
    return {};
  });
  if (s.ok())
    out = lease;
  return s;
}
Status Service::CloseSession(const Mutation& m, uint64_t id) {
  std::monostate ignored;
  return Decide(m, MutationMethod::CloseSession, 0, Arguments().Add(id), ignored,
                [&](Transaction& tx, Change&) -> Status {
                  const auto* session = tx.Get<SessionRecord>({Table::Session, id});
                  if (!session) return {KYTESTORE_NOT_FOUND, "unknown session"};
                  if (!session->closed) {
                    tx.Erase({Table::SessionExpiry, session->expires, id});
                    tx.Put({Table::Session, id}, SessionRecord{0, 0, true});
                    tx.Put({Table::SessionExpiry, tx.NowMicros(), id}, uint64_t{0});
                  }
                  return {};
                });
}
}  // namespace kyte::meta
