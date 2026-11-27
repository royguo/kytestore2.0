#include "blob_read_batch.h"
#ifdef KYTE_BLOB_DATA_CLIENT
#include "kyte/protocol/uaw_tail.h"

namespace kytestore::blob {
void BlobReadBatch::Add(const kyte::meta::ReadSlice& slice, size_t row, size_t slot, uint64_t offset, size_t length,
                        bool redo) {
  const auto source = slice.Source(slot);
  inputs_.push_back(
      {row, slot, source.target, source.endpoint, source.id, source.uid, offset, length, redo, charge_.Sibling()});
}
void BlobReadBatch::Submit(size_t i) {
  auto& input = inputs_[i];
  const auto packet = tail_ ? ec_.stripe_size_bytes / ec_.data_units : 0;
  if (!input.charge.TryGrow(128 + input.length + 2ULL * packet)) {
    Complete({i, {KYTESTORE_OUT_OF_MEMORY, {}}, {}});
    return;
  }
  auto code = BlobExecutor::Units().Post(runtime_, [self = shared_from_this(), i](bool started) {
    if (started)
      self->Run(i);
    else
      self->Complete({i, {KYTESTORE_OUT_OF_MEMORY, {}}, {}});
  });
  if (code) Complete({i, {code, "cannot schedule shard read"}, {}});
}
void BlobReadBatch::Run(size_t i) {
  Reply reply{i, {}, {}};
  try {
    const size_t waves = (inputs_.size() + BlobExecutor::kUnitWorkers - 1) / BlobExecutor::kUnitWorkers;
    BlobDeadline scope(deadline_.Capped(deadline_.Remaining() / waves));
    BlobReadSlots::Permit permit(slots_.get());
    {
      std::lock_guard lock(mutex_);
      if (finished_) return;
    }
    reply.status = permit.Expired() ? Status{KYTESTORE_DEADLINE_EXCEEDED, "donor read window deadline", KYTESTORE_BUSY}
                                    : Fetch(inputs_[i], reply.bytes, reply.cooling);
  } catch (const std::bad_alloc&) {
    reply.status.code = KYTESTORE_OUT_OF_MEMORY;
  } catch (...) {
    reply.status.code = KYTESTORE_INTERNAL;
  }
  Complete(std::move(reply));
}
Status BlobReadBatch::Fetch(const Input& input, std::string& bytes, bool& cooling) {
  if (BlobDeadline::Current().Expired()) return {KYTESTORE_DEADLINE_EXCEEDED, {}};
  bytes.resize(input.length);
  const kyte::meta::ReadSlice::Unit source{input.target, input.endpoint, input.chunk,
                                           input.uid,    group_,         static_cast<uint16_t>(input.slot)};
  auto status = runtime_->disks.Read(blob_, source, input.offset, bytes.data(), bytes.size(), probe_, cooling);
  if (!status.ok()) return status;
  if (input.redo) {
    std::string parity;
    if (!kyte::protocol::UawTail::Parity(bytes, *tail_, group_, ec_, input.row - ec_.data_units, parity)) {
      runtime_->disks.RejectRedoRange(source, input.offset, input.length);
      return {KYTESTORE_CRC_FAILED, "redo differs from published tail"};
    }
    bytes = std::move(parity);
  } else if (tail_) {
    bytes.resize(ec_.stripe_size_bytes / ec_.data_units, 0);
  }
  return {};
}
void BlobReadBatch::Complete(Reply reply) {
  std::lock_guard lock(mutex_);
  if (finished_) return;
  replies_[written_++] = std::move(reply);
  ready_.notify_one();
}
bool BlobReadBatch::Next(Reply& reply, bool allow_spare) {
  // A slow verified row may be replaced by another independent equation.
  constexpr uint64_t spare_delay_us = 2000;
  auto wait = deadline_.Remaining();
  if (allow_spare) wait = std::min(wait, spare_delay_us);
  std::unique_lock lock(mutex_);
  if (!ready_.wait_for(lock, std::chrono::microseconds(wait), [&] { return read_ < written_; })) return false;
  reply = std::move(replies_[read_++]);
  return true;
}
void BlobReadBatch::Finish() {
  std::lock_guard lock(mutex_);
  finished_ = true;
}
}  // namespace kytestore::blob
#endif
