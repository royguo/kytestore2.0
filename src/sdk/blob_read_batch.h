#pragma once
#include <array>

#include "blob_condition.h"
#include "blob_executor.h"
#include "blob_runtime.h"

namespace kytestore::blob {
// All data reachable by a late donor reply belongs to this batch or its runtime.
class BlobReadBatch : public std::enable_shared_from_this<BlobReadBatch> {
 public:
  struct Input {
    size_t row;                            // Equation row used by the decoder.
    size_t slot;                           // Physical slot supplying the row.
    ChunkServerTarget target;              // Expected stable disk identity.
    ChunkServerEndpoint endpoint;          // Source network address.
    uint64_t chunk;                        // Physical Chunk ID.
    uint64_t uid;                          // Expected source incarnation.
    uint64_t offset;                       // Unit-relative source offset in bytes.
    size_t length;                         // Requested physical bytes.
    bool redo;                             // Read requires decoding a redo record.
    memory::InstanceBudget::Lease charge;  // Memory reserved for this source attempt.
  };
  struct Reply {
    size_t index = 0;      // Index of the corresponding source task.
    Status status;         // Final status of that source read.
    std::string bytes;     // Returned source payload.
    bool cooling = false;  // Source was under cooldown.
  };
  BlobReadBatch(std::shared_ptr<BlobRuntime> runtime, BlobId blob, const kyte::meta::ReadSlice& slice, EcLayout ec,
                bool tail, bool probe, memory::InstanceBudget::Lease charge, std::shared_ptr<BlobReadSlots> slots)
      : runtime_(std::move(runtime)),
        slots_(std::move(slots)),
        charge_(std::move(charge)),
        blob_(blob),
        group_(slice.group_id),
        ec_(ec),
        tail_(tail ? slice.tail : std::nullopt),
        deadline_(BlobDeadline::Current()),
        probe_(probe) {}
  void Add(const kyte::meta::ReadSlice&, size_t row, size_t slot, uint64_t offset, size_t length, bool redo);
  const Input& Source(size_t i) const { return inputs_[i]; }
  size_t Size() const { return inputs_.size(); }
  void Submit(size_t i);
  bool Next(Reply&, bool allow_spare);
  void Finish();

 private:
  void Run(size_t i);
  void Complete(Reply);
  Status Fetch(const Input&, std::string&, bool& cooling);
  std::shared_ptr<BlobRuntime> runtime_;
  std::shared_ptr<BlobReadSlots> slots_;
  memory::InstanceBudget::Lease charge_;
  BlobId blob_;
  uint64_t group_;
  EcLayout ec_;
  std::optional<kyte::meta::ReadTail> tail_;
  BlobDeadline::Deadline deadline_;
  bool probe_;
  std::vector<Input> inputs_;
  std::mutex mutex_;
  BlobCondition ready_;
  std::array<Reply, kyte::meta::ReadMapInfo::kMaxSlots> replies_;
  size_t written_ = 0, read_ = 0;
  bool finished_ = false;
};
}  // namespace kytestore::blob
