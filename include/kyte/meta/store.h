#pragma once

#include <compare>
#include <functional>
#include <span>
#include <string>

#include "kyte/meta/maintenance.h"

namespace kyte::meta {
// The numeric tag is the first byte of a version 1 MS storage key.
enum class Table : uint8_t {
  Sequence = 0,
  Session = 1,
  Blob = 2,
  Name = 3,
  Alias = 4,
  OwnerBlob = 5,
  Group = 6,
  Mapping = 7,
  Physical = 8,
  Operation = 9,
  Work = 10,
  Ready = 11,
  Disk = 12,
  Reclaim = 13,
  SessionExpiry = 14
};
struct StoreKey {
  Table table;         // Logical MS table determining key interpretation.
  uint64_t owner = 0;  // Primary owner or scope within the table.
  uint64_t index = 0;  // Secondary numeric key within the owner.
  std::string name;    // Optional byte-exact name suffix.
  auto operator<=>(const StoreKey&) const = default;
};

// Point and range reads cannot express I/O failure through a missing key or an empty page.
// Abort the whole transaction and preserve its storage status at the service boundary.
struct StoreFailure {
  Status status;       // Underlying metadata access failure.
  int table = -1;      // Table tag involved when available.
  uint64_t owner = 0;  // Primary key scope involved.
  uint64_t index = 0;  // Secondary key involved.
};

struct SessionRecord {
  uint64_t expires = 0;   // Expiry on the metastore clock in microseconds.
  uint64_t renew_sn = 0;  // Last accepted renewal sequence.
  bool closed = false;    // Session no longer grants writer authority.
};
struct OperationRecord {
  MutationMethod method{};  // Original mutation method.
  Digest arguments{};       // Digest of the canonical arguments checked on replay.
  OperationState state;     // Pending or completed operation decision.
};
struct BlobRecord {
  BlobState state;          // Published Blob metadata.
  uint64_t owner = 0;       // Session ID currently holding write ownership.
  uint64_t epoch = 0;       // Monotonic writer generation.
  uint64_t next_index = 0;  // Next group index to allocate.
  uint64_t active = 0;      // Committed active group ID, zero when absent.
  uint64_t prepared = 0;    // Private candidate group ID, zero when absent.
  bool deleted = false;     // Last name has been retired.
  bool recovering = false;  // Writer fencing and EOF recovery are in progress.
  // A pending destructive decision excludes new writers while CS evidence is collected.
  std::optional<StoreKey> pending;  // Persisted control mutation awaiting its decision.
  uint64_t requested_end = 0;       // Requested boundary of the pending operation.
  uint64_t last_frozen_group = 0;   // Placement hint until the successor binds a fresh group.
};
enum class GroupState { Prepared, Active, Sealed, Retired };
struct SlotIncident {
  uint16_t slot = 0;             // Affected group slot.
  uint64_t task_id = 0;          // Persistent inspection or repair job.
  uint64_t first_failed_us = 0;  // First confirmed failure on the metastore clock in microseconds.
  // A fresh unit ID keeps retries and deferred cleanup distinct from every published incarnation.
  std::optional<ReplicaSlot> spare;  // Candidate replacement binding.
  ReplicaRevisions authority{};      // Revisions authorizing repair of this slot.
  std::string failed_spare_node;     // Previous failed spare to avoid on reselection.
  uint64_t avoid_until_us = 0;       // Metastore deadline for avoiding that spare in microseconds.
};
struct GroupRecord {
  uint64_t creation_tag = 0;                  // Token for discovering staged units created from this plan.
  BlobId blob{};                              // Owning logical Blob.
  GroupState state = GroupState::Prepared;    // Current placement lifecycle phase.
  SealedChunk chunk;                          // Layout, mapped length and authoritative seal data.
  uint64_t confirmed = 0;                     // Group-relative checked-in byte boundary.
  uint64_t last_request_sn = 0;               // Most recent accepted writer request sequence.
  uint64_t source_revision = 0;               // Revision of the repair donor set.
  uint64_t isolated_slots = 0;                // Bitmask excluding physical slots from published routes.
  uint64_t binding_revision = 1;              // Revision of the current physical bindings.
  std::vector<SlotIncident> incidents;        // Sparse, at most one per slot.
  std::vector<bool> durable;                  // Durable seal evidence indexed by slot.
  uint64_t freeze_operation_id = 0;           // Token identifying the current freeze decision.
  std::optional<uint64_t> previous_redo_end;  // Previous common redo cut considered by recovery.
  uint64_t verify_task = 0;                   // Worker task validating the candidate UAW tail.
  std::optional<FrozenRange> seal_digest;     // Verified suffix used for conditional readmission.
  std::optional<VerifiedTail> verified_tail;  // Verified UAW equations for the adopted cut.
  // Keep one reusable physical work ticket per slot throughout a recovery.
  std::vector<uint64_t> fence_tasks;                            // Persistent fence-work IDs indexed by slot.
  std::vector<std::optional<FenceReceipt>> fences;              // Accepted freeze receipts indexed by slot.
  std::vector<std::optional<ReplicaObservation>> observations;  // Last direct CS observations indexed by slot.
  uint64_t installation_watches = 0;       // One durable post-install observation per physical slot.
  std::vector<uint64_t> repair_revisions;  // Most recent repair decision per slot.
  std::vector<uint64_t> delete_revisions;  // Conditional deletion decision per slot.
  // A nonzero delete revision on a sealed group retires this particular binding
  // at writer succession. The slot remains available for a verified replacement.
  bool RetiringBinding(size_t slot) const {
    return state == GroupState::Sealed && slot < delete_revisions.size() && delete_revisions[slot] != 0;
  }
};
struct TaskRecord {
  ReplicaWork work;                              // Target, claim and typed work arguments.
  uint64_t expires = 0;                          // Next eligible time or active claim expiry on the metastore clock.
  uint64_t target_failed_since_us = 0;           // First directly observed target failure in microseconds.
  bool complete = false;                         // An accepted final receipt finished this job.
  uint32_t failures = 0;                         // Number of failed attempts used for backoff.
  kytestore_status_t last_error = KYTESTORE_OK;  // Latest failure status available to the scheduler.
};
struct DiskRecord {
  uint64_t session = 0;    // Current registration session of the disk.
  uint64_t report_sn = 0;  // Last accepted inventory report sequence.
  Digest report_digest{};  // Digest used to recognize replays of that report.
};
using StoreRow =
    std::variant<uint64_t, SessionRecord, BlobRecord, GroupRecord, OperationRecord, TaskRecord, DiskRecord>;
using StorePage = std::vector<std::pair<StoreKey, StoreRow>>;

// Serializable reads and writes, including key ranges. Use the store's clock for leases.
// Views returned by Find remain valid until that key is written or the transaction ends.
class Transaction {
 public:
  virtual ~Transaction() = default;
  virtual uint64_t NowMicros() const = 0;
  virtual const StoreRow* Find(const StoreKey&) const = 0;
  // Both keys are inclusive. Reverse selects the last matching keys first.
  virtual StorePage Range(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse = false) const = 0;
  // Read one bounded batch in caller order. The SQL backend fetches all bodies in one query.
  virtual std::vector<GroupRecord> ReadGroups(std::span<const uint64_t> ids) const {
    std::vector<GroupRecord> groups;
    groups.reserve(ids.size());
    for (auto id : ids) groups.push_back(Required<GroupRecord>({Table::Group, id}));
    return groups;
  }
  virtual void Put(StoreKey, StoreRow) = 0;
  virtual void Erase(const StoreKey&) = 0;
  virtual void DiscardWrites() = 0;
  template <class T>
  const T* Get(const StoreKey& key) const {
    const auto* row = Find(key);
    if (!row) return nullptr;
    if (const auto* value = std::get_if<T>(row)) return value;
    throw StoreFailure{{KYTESTORE_CORRUPTION, "unexpected MS record type"}, int(key.table), key.owner, key.index};
  }
  template <class T>
  const T& Required(const StoreKey& key) const {
    if (const auto* value = Get<T>(key)) return *value;
    throw StoreFailure{{KYTESTORE_CORRUPTION, "referenced MS record is missing"}, int(key.table), key.owner, key.index};
  }
};
class MetadataStore {
 public:
  virtual ~MetadataStore() = default;
  // One store belongs to one cluster namespace. Invoke the callback at most once per call.
  // Failed callbacks and pre-commit failures roll back. A lost commit reply is OutcomeUnknown.
  virtual Status Run(const Call&, bool writable, const std::function<Status(Transaction&)>&) = 0;
};

class ChunkControlClient : public ReplicaInspectionClient {
 public:
  virtual Status InspectTail(const Call&, const ChunkPlan&, uint64_t& upper_bound) = 0;
  // Validate the plan/instance at the CS. For an unbound instance, verify its persisted
  // creation plan before acting. Physical effects must be idempotent across claim generations.
  virtual Status ApplyWork(const Call&, const ReplicaWork&, WorkEvidence&) = 0;
};
}  // namespace kyte::meta
