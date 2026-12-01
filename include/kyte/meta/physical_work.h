#pragma once
#include <atomic>

#include "kyte/meta/store.h"

namespace kyte::meta {
struct WorkClaimWindow;

struct WorkResult {
  ReplicaWork work;       // Committed claim with the authority and local instance bound to this operation.
  Status executed;        // Physical attempt outcome, including dependency failures.
  WorkEvidence evidence;  // Proof from this attempt, validated by the catalog before publication.
};

// The scheduler can lease decisions and return evidence. It has no access to Blob or Group mutations.
class PhysicalWorkQueue {
 public:
  virtual ~PhysicalWorkQueue() = default;
  virtual bool YieldToForeground() = 0;
  virtual Status ClaimReady(const Call&, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>&,
                            bool& advanced, WorkClaimWindow*) = 0;
  virtual Status ReportResults(const Call&, std::span<WorkResult>) = 0;
};

// Executes already-authorized work outside SQL transactions. ChunkControl owns individual device operations.
class PhysicalExecutor {
 public:
  explicit PhysicalExecutor(ChunkControlClient& chunks) : chunks_(chunks) {}
  void ExecuteBatch(const Call&, std::span<WorkResult>);
  void ExecuteWork(const Call&, WorkResult&);
  // Called by the single claim coordinator when it hands off packets or collects their results.
  void SetInflight(unsigned packets) {
    inflight_.store(packets, std::memory_order_relaxed);
    if (packets > peak_.load(std::memory_order_relaxed)) peak_.store(packets, std::memory_order_relaxed);
  }
  unsigned Inflight() const { return inflight_.load(std::memory_order_relaxed); }
  unsigned PeakInflight() const { return peak_.load(std::memory_order_relaxed); }
  uint64_t Calls() const { return calls_.load(std::memory_order_relaxed); }
  uint64_t ElapsedUs() const { return elapsed_us_.load(std::memory_order_relaxed); }
  uint64_t SealBatches() const { return seal_batches_.load(std::memory_order_relaxed); }
  uint64_t SealSlots() const { return seal_slots_.load(std::memory_order_relaxed); }

 private:
  ChunkControlClient& chunks_;
  std::atomic<unsigned> inflight_{}, peak_{};
  std::atomic<uint64_t> calls_{}, elapsed_us_{}, seal_batches_{}, seal_slots_{};
};
}  // namespace kyte::meta
