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
  if (!s.ok() || std::holds_alternative<std::monostate>(decision)) return s;

  // The last binding has been retired. The MS worker owns fencing, including
  // after a client disconnect. Poll its durable decision under the original deadline.
  constexpr uint64_t first_poll_us = 10'000, max_poll_us = 250'000;
  uint64_t backoff = first_poll_us;
  uint64_t hint = std::get<Pending>(decision).retry_after_us;
  while (const auto remaining = BlobDeadline::Current().Remaining()) {
    const auto delay = std::min(remaining, std::max(backoff, hint));
#ifdef KYTE_BLOB_DATA_CLIENT
    if (auto* task = kytestore_io_current()) kytestore_io_park(task, delay);
    else
#endif
      std::this_thread::sleep_for(std::chrono::microseconds(delay));
    if (BlobDeadline::Current().Expired()) break;
    OperationState state;
    s = Request(Wire::Op::QueryOperation, blob, state, query);
    if (s.ok()) {
      if (auto* done = std::get_if<CompletedOperation>(&state)) {
        if (!std::holds_alternative<std::monostate>(done->value) ||
            !client::IsValidCode(done->status.code) || !client::IsValidCode(done->status.cause_code))
          return {KYTESTORE_OUTCOME_UNKNOWN, "invalid removal decision", KYTESTORE_PROTOCOL_ERROR};
        return std::move(done->status);
      }
      const auto* pending = std::get_if<Pending>(&state);
      if (!pending) return {KYTESTORE_OUTCOME_UNKNOWN, "accepted removal has no decision record", KYTESTORE_NOT_FOUND};
      hint = pending->retry_after_us;
    } else if (s.code != KYTESTORE_UNAVAILABLE && s.code != KYTESTORE_BUSY &&
               s.code != KYTESTORE_IO_TIMEOUT && s.code != KYTESTORE_DEADLINE_EXCEEDED) {
      return {KYTESTORE_OUTCOME_UNKNOWN, std::move(s.message), s.cause_code ? s.cause_code : s.code};
    }
    backoff = std::min(backoff * 2, max_poll_us);
  }
  return {KYTESTORE_OUTCOME_UNKNOWN, "removal awaits writer fencing", KYTESTORE_DEADLINE_EXCEEDED};
}
}  // namespace kytestore::blob
