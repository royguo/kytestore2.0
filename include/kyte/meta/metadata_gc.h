#pragma once

#include <atomic>
#include <chrono>

#include "kyte/meta/store.h"
#include "kyte/protocol/openmetrics_counters.h"

namespace kyte::meta {
struct GcRound {
  bool busy = false;       // A bounded batch filled. Schedule another slice.
  uint32_t examined = 0;   // Due candidates considered, including blocked objects.
  uint32_t collected = 0;  // Candidates completely retired in committed transactions.
  uint32_t deferred = 0;   // Candidates moved to a later check or another page of the same group.
  uint32_t contended = 0;  // Candidates skipped after encountering a foreground lock.
  uint32_t audited = 0;    // Events acknowledged after durable delivery in this round.
};

// A namespace-local collector. Only the three transition hooks participate in foreground transactions.
class MetadataGc {
 public:
  explicit MetadataGc(MetadataStore& store) : store_(store) {}
  using Sink = std::function<Status(uint64_t, const StoreKey&, const AuditBatch&)>;
  static constexpr unsigned kDefaultIntervalSeconds = 60;
  static constexpr unsigned kMaxIntervalSeconds = 86400;
  static constexpr size_t kCandidatePage = 32, kTaskPage = 8, kAuditPage = 16;
  static constexpr uint64_t kLeaseUs = 5'000'000, kDeferredUs = 60'000'000;
  static constexpr size_t kBodyBudget = 256 * 1024;  // Finish an indivisible record, then yield the transaction.
  static constexpr auto kSliceBudget = std::chrono::milliseconds(20);
  // A busy worker spends at most about a tenth of wall time in the shared database over successive slices.
  static std::chrono::milliseconds NextDelay(std::chrono::microseconds elapsed);
  static void Schedule(Transaction&, Table object, uint64_t id, uint64_t earliest = 0);
  static void Member(Transaction&, uint64_t blob, uint64_t group, uint64_t task);
  // Use the same owner key when inserting work and its secondary indexes in one batch.
  static StoreKey MemberKey(uint64_t blob, uint64_t group, uint64_t task);
  // Each slice elects a worker, delivers committed events and revalidates due candidates. The sink is always invoked
  // outside a SQL transaction.
  Status Run(const Call&, std::string_view worker, const Sink&, GcRound&);
  static Status AppendAuditFile(std::string_view path, uint64_t ns, const StoreKey&, const AuditBatch&);
  void Metrics(protocol::OpenMetricsCounters&) const;

 private:
  enum class Result { Done, Blocked, More };
  static bool Authorized(const GcStateRecord&, const GcStateRecord&, uint64_t now);
  Status Relay(const Call&, const GcStateRecord&, const Sink&, GcRound&);
  static Result Sweep(Transaction&, Table, uint64_t id, uint64_t& cursor);
  static Result SweepGroup(Transaction&, uint64_t id, uint64_t& cursor);
  MetadataStore& store_;
  std::atomic<uint64_t> collected_{0}, deferred_{0}, contended_{0}, delivered_{0}, failed_{0}, elapsed_us_{0};
  std::atomic<uint64_t> audit_depth_{0}, oldest_due_age_us_{0};
};
}  // namespace kyte::meta
