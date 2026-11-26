#include "blob_directory.h"
#include "kyte/meta/arguments.h"
#include <chrono>
#include <thread>

namespace kytestore::blob {
Status BlobDirectory::Remove(BlobId blob, std::optional<std::string_view> name) {
  using namespace kyte::meta;
  BlobDeadline scope(BlobDeadline::Current().Capped(timeout_us_));
  OperationQuery query{{}, name ? MutationMethod::UnlinkBlob : MutationMethod::DeleteBlob, blob,
                       Arguments::Removal(blob, name).Hash()};
  Decision<std::monostate> decision;
  auto s = name ? RequestWithId(query.operation_id, Wire::Op::Unlink, blob, decision, blob, *name)
                : RequestWithId(query.operation_id, Wire::Op::DeleteBlob, blob, decision, blob);
  std::monostate result;
  return Complete(std::move(s), query, decision, result);
}

Status BlobDirectory::Truncate(BlobId blob, uint64_t end) {
  using namespace kyte::meta;
  BlobDeadline scope(BlobDeadline::Current().Capped(timeout_us_));
  OperationQuery query{{}, MutationMethod::TruncateBlob, blob, Arguments().Add(blob).Add(end).Hash()};
  AdoptedEnd result;
  Decision<AdoptedEnd> decision;
  auto s = RequestWhenReady(query.operation_id, Wire::Op::Truncate, blob, decision, blob, end);
  s = Complete(std::move(s), query, decision, result);
  if (s.ok() && result.adopted_end != end)
    return {KYTESTORE_OUTCOME_UNKNOWN, "truncate decision has a different EOF", KYTESTORE_PROTOCOL_ERROR};
  return s;
}
Status BlobDirectory::FTruncate(BlobId blob, uint64_t before, uint64_t& first) {
  using namespace kyte::meta;
  BlobDeadline scope(BlobDeadline::Current().Capped(timeout_us_));
  OperationQuery query{{}, MutationMethod::FTruncateBlob, blob, Arguments().Add(blob).Add(before).Hash()};
  RetainedStart result;
  Decision<RetainedStart> decision;
  auto s = RequestWhenReady(query.operation_id, Wire::Op::FTruncate, blob, decision, blob, before);
  s = Complete(std::move(s), query, decision, result);
  if (s.ok()) first = result.first_valid_offset;
  return s;
}
Status BlobDirectory::Sync(const kyte::meta::WriterProgress& writer, uint64_t end, uint64_t slots,
                           kyte::meta::OperationId& id, kyte::meta::DurableEnd& result) {
  using namespace kyte::meta;
  auto blob = writer.position.owner.blob;
  OperationQuery query{id, MutationMethod::SyncWriter, blob, Arguments().Add(writer).Add(end).Add(slots).Hash()};
  Decision<DurableEnd> decision;
  auto s = RequestWhenReady(query.operation_id, Wire::Op::Sync, blob, decision, writer, end, slots);
  id = query.operation_id;
  if (s.code == KYTESTORE_BUSY && BlobDeadline::Current().Expired())
    return {KYTESTORE_DEADLINE_EXCEEDED, "durability barrier still waiting for receipts"};
  return Complete(std::move(s), query, decision, result);
}

bool BlobDirectory::WaitForDecision(uint64_t& backoff, uint64_t hint) {
  const auto remaining = BlobDeadline::Current().Remaining();
  if (!remaining) return false;
  const auto delay = std::min(remaining, std::max(backoff, hint));
  backoff = std::min<uint64_t>(backoff * 2, 250'000);
#ifdef KYTE_BLOB_DATA_CLIENT
  if (auto* task = kytestore_io_current()) kytestore_io_park(task, delay);
  else
#endif
    std::this_thread::sleep_for(std::chrono::microseconds(delay));
  return !BlobDeadline::Current().Expired();
}

Status BlobDirectory::Await(const kyte::meta::OperationQuery& query, kyte::meta::Pending pending,
                            kyte::meta::OperationValue& result) {
  using namespace kyte::meta;
  const auto blob = *query.blob;
  uint64_t backoff = 10'000;
  uint64_t hint = pending.retry_after_us;
  while (WaitForDecision(backoff, hint)) {
    OperationState state;
    auto s = Request(Wire::Op::QueryOperation, blob, state, query);
    if (s.ok()) {
      if (auto* done = std::get_if<CompletedOperation>(&state)) {
        if (!client::IsValidCode(done->status.code) || !client::IsValidCode(done->status.cause_code))
          return {KYTESTORE_OUTCOME_UNKNOWN, "invalid metadata decision", KYTESTORE_PROTOCOL_ERROR};
        result = std::move(done->value);
        return std::move(done->status);
      }
      const auto* pending = std::get_if<Pending>(&state);
      if (!pending) return {KYTESTORE_OUTCOME_UNKNOWN, "accepted operation has no decision record", KYTESTORE_NOT_FOUND};
      hint = pending->retry_after_us;
    } else if (s.code != KYTESTORE_UNAVAILABLE && s.code != KYTESTORE_BUSY &&
               s.code != KYTESTORE_IO_TIMEOUT && s.code != KYTESTORE_DEADLINE_EXCEEDED) {
      return {KYTESTORE_OUTCOME_UNKNOWN, std::move(s.message), s.cause_code ? s.cause_code : s.code};
    }
  }
  return {KYTESTORE_OUTCOME_UNKNOWN, "metadata decision still pending", KYTESTORE_DEADLINE_EXCEEDED};
}
}  // namespace kytestore::blob
