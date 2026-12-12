#include <rocksdb/write_batch.h>

#include "bucket/encoding.h"
#include "bucket/store.h"

namespace kytestore::kitecache {
// A single aggregate in Policy CF avoids scanning data or fetching separated values on reopen.
// The empty total is represented by absence so fully deleted buckets can release their last SST.
static constexpr std::string_view kCharge = "B/bytes";

Status BucketStore::RecoverCharge(uint32_t minimum) {
  engine::PinnableSlice raw;
  auto s = db_->Get({}, handles_[kPolicy], kCharge, &raw);
  if (s.IsNotFound() && !minimum) return {};  // A live empty key with an empty value costs zero.
  if (s.IsNotFound()) return {KYTESTORE_CORRUPTION, "missing cache charge"};
  if (!s.ok()) return EngineStatus(s);
  if (raw.size() != 8) return {KYTESTORE_CORRUPTION, "invalid cache charge"};
  auto size = encoding::Read(raw.ToStringView());
  if (!size || size < minimum || size > capacity_) return {KYTESTORE_CORRUPTION, "inconsistent cache charge"};
  charged_ = size;
  return {};
}

Status BucketStore::Retire(engine::WriteBatch& batch, std::string_view key, Policy old, Policy next, uint64_t& budget) {
  // The compaction filter may already have discarded an expired payload. Its original length
  // is still authoritative until the same WriteBatch retires the policy row and adjusts the sum.
  if (old.bytes > budget) return {KYTESTORE_CORRUPTION, "cache charge underflow"};
  budget -= old.bytes;
  if (!next.rank || old.deadline != next.deadline) {
    auto s = batch.Delete(handles_[kData], BucketKey::Encode(key, old.deadline));
    if (!s.ok()) return EngineStatus(s);
  }
  return StagePolicy(batch, key, old, next);
}

Status BucketStore::Commit(engine::WriteBatch& batch, bool data_changed, std::optional<uint64_t> charge) {
  // Same-size overwrites, promotions and Touch have no additional counter write. The in-memory
  // mirror advances only when both CFs accept the whole batch. Atomic flush keeps them together.
  if (charge && *charge != charged_) {
    if (*charge > capacity_) return {KYTESTORE_CORRUPTION, "cache admission exceeds capacity"};
    std::string encoded;
    encoding::Append(encoded, *charge, 8);
    auto* policy = handles_[kPolicy];
    auto s = *charge ? batch.Put(policy, kCharge, encoded) : batch.Delete(policy, kCharge);
    if (!s.ok()) return EngineStatus(s);
  }
  if (data_changed) cursor_.reset();
  auto s = db_->Write(writes_, &batch);
  if (s.ok()) {
    ++revision_;
    if (charge) charged_ = *charge;
  }
  return EngineStatus(s);
}
}  // namespace kytestore::kitecache
