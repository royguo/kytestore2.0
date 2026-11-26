#pragma once

#include "kyte/meta/maintenance.h"
#include <compare>
#include <functional>
#include <span>
#include <string>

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
  Table table;
  uint64_t owner = 0, index = 0;
  std::string name;
  auto operator<=>(const StoreKey&) const = default;
};

// Point and range reads cannot express I/O failure through a missing key or an empty page.
// Abort the whole transaction and preserve its storage status at the service boundary.
struct StoreFailure {
  Status status;
  int table = -1;
  uint64_t owner = 0, index = 0;
};

struct SessionRecord {
  uint64_t expires = 0, renew_sn = 0;
  bool closed = false;
};
struct OperationRecord {
  MutationMethod method{};
  Digest arguments{};
  OperationState state;
};
struct BlobRecord {
  BlobState state;
  uint64_t owner = 0, epoch = 0, next_index = 0, active = 0, prepared = 0;
  bool deleted = false, recovering = false;
  // A pending destructive decision excludes new writers while CS evidence is collected.
  std::optional<StoreKey> pending;
  uint64_t requested_end = 0;
  uint64_t last_frozen_group = 0;  // Placement hint until the successor binds a fresh group.
};
enum class GroupState { Prepared, Active, Sealed, Retired };
struct SlotIncident {
  uint16_t slot = 0;
  uint64_t task_id = 0, first_failed_us = 0;
  // A fresh unit ID keeps retries and deferred cleanup distinct from every published incarnation.
  std::optional<ReplicaSlot> spare;
  ReplicaRevisions authority{};
  std::string failed_spare_node;
  uint64_t avoid_until_us = 0;
};
struct GroupRecord {
  uint64_t creation_tag = 0;
  BlobId blob{};
  GroupState state = GroupState::Prepared;
  SealedChunk chunk;
  uint64_t confirmed = 0;
  uint64_t last_request_sn = 0;
  uint64_t source_revision = 0;
  uint64_t isolated_slots = 0, binding_revision = 1;
  std::vector<SlotIncident> incidents;  // Sparse, at most one per slot.
  std::vector<bool> durable;
  uint64_t freeze_operation_id = 0;
  std::optional<uint64_t> previous_redo_end;
  uint64_t verify_task = 0;
  std::optional<FrozenRange> seal_digest;
  std::optional<VerifiedTail> verified_tail;
  // Keep one reusable physical work ticket per slot throughout a recovery.
  std::vector<uint64_t> fence_tasks;
  std::vector<std::optional<FenceReceipt>> fences;
  std::vector<std::optional<ReplicaObservation>> observations;
  uint64_t installation_watches = 0;  // One durable post-install observation per physical slot.
  std::vector<uint64_t> repair_revisions;
  std::vector<uint64_t> delete_revisions;
  // A nonzero delete revision on a sealed group retires this particular binding
  // at writer succession. The slot remains available for a verified replacement.
  bool RetiringBinding(size_t slot) const {
    return state == GroupState::Sealed && slot < delete_revisions.size() && delete_revisions[slot] != 0;
  }
};
struct TaskRecord {
  ReplicaWork work;
  uint64_t expires = 0, target_failed_since_us = 0;
  bool complete = false;
  uint32_t failures = 0;
  kytestore_status_t last_error = KYTESTORE_OK;
};
struct DiskRecord {
  uint64_t session = 0, report_sn = 0;
  Digest report_digest{};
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
  virtual StorePage Range(const StoreKey& first, const StoreKey& last, size_t limit,
                          bool reverse = false) const = 0;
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
