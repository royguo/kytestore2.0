#pragma once

#include <span>
#include <string_view>

#include "kyte/meta/types.h"
#include "kytestore/client/types.h"

namespace kyte::meta {
struct DiskSession {
  kytestore::ChunkServerTarget target;
  uint64_t session_id = 0;  // Current RS registration of this disk.
};

struct ReplicaObservation {
  uint64_t creation_epoch = 0, placement_revision = 0;
  uint16_t slot = 0;
  kytestore::client::ChunkInfo info;  // Includes Chunk ID, UID, health and damaged page ranges.
};

struct RepairSource {
  uint64_t chunk_id = 0;
  ReplicaSlot replica;
};

struct ReplicaRevisions {
  uint64_t seal = 0, placement = 0, trim = 0, sources = 0;
  bool operator==(const ReplicaRevisions&) const = default;
};
struct RepairView {
  SealedChunk chunk;  // Seal length/revision and the entire authoritative trim decision.
  std::vector<RepairSource> sources;
  ReplicaRevisions revisions;
  bool install_missing = false;
  bool unchanged = false;  // The complete view is safe to use even on a cache hit.
};

struct ReplicaWorkTarget {
  ChunkKey chunk;
  ReplicaSlot replica;
};
struct FenceWork {
  uint64_t writer_epoch = 0, freeze_operation_id = 0;
  kytestore::EcLayout layout{};
  uint64_t redo_end = 0;                // Verify the record ending at this common frozen offset.
  std::optional<uint64_t> digest_from;  // Replicated writers already checked in the prefix before this byte.
};
struct FenceRequest {
  ReplicaWorkTarget target;
  FenceWork writer;
};
struct FrozenRedo {
  uint64_t stripe_begin = 0, version = 0, window_start = 0, previous_end = 0;
  uint32_t visible = 0;
  Digest digest{};
  bool operator==(const FrozenRedo&) const = default;
  bool Valid(const FenceWork& work) const {
    const auto stripe = work.layout.stripe_size_bytes;
    return version && visible && visible < stripe && stripe_begin % stripe == 0 && digest != Digest{} &&
           window_start <= previous_end && previous_end < work.redo_end;
  }
};
struct FenceReceipt {
  FenceRequest fence;
  uint64_t fence_revision = 0;
  kytestore::client::ReplicaDescriptor stable;
  Digest content_digest{};  // Multiple copies compare the frozen suffix beyond the last Checkin.
  std::optional<FrozenRedo> redo;
  bool absent = false;  // CS proved the plan was never materialized and durably fenced late Create.
};

struct FrozenRange {
  uint64_t begin = 0;
  Digest digest{};
};
struct VerifyTailWork {
  ChunkPlan plan;
  ReadTail cut;
  uint64_t sources = 0;
};
struct VerifiedTail {
  uint64_t matching = 0;
  // Expected hashes by equation row. A returning disk must prove its bytes before it becomes routable.
  std::vector<Digest> hashes;
};
struct SealWork {
  uint64_t seal_length = 0, seal_time = 0;
  kytestore::ChunkFreezeToken freeze{};
  bool admit = false;  // This slot was outside the adopted read route.
  std::optional<FrozenRange> proof;
  std::optional<ReadTail> redo;
  kytestore::EcLayout layout{};
};
struct RepairWork {
  kytestore::client::ChunkRepairRequest request;
  uint64_t writer_epoch = 0;
  bool observe_installation = false;  // The CS has verified a staged replacement before its local journal commit.
};
struct DeleteWork {
  uint64_t creation_tag = 0;  // An unbound target requires tagged discovery before UID-conditional deletion.
};
struct CheckChunkWork {
  // A single direct inspection of the currently published binding.
  uint64_t writer_epoch = 0;
  bool consider_spare = false;
};
struct InstallWork {
  ReplicaRevisions authority;
  uint64_t writer_epoch = 0;
};
struct CleanupWork {
  // A detached Frozen unit must first consume the controller's original final seal.
  std::optional<SealWork> final_seal;
  uint64_t seal_revision = 0;
};
struct ResolutionFailed {};          // The control plane could not resolve the target.
struct InstallTargetUnavailable {};  // Direct target failure, distinct from a source or an RS outage.
struct ChunkProbe {
  // An empty observation means the named binding could not be reached or was absent.
  std::optional<ReplicaObservation> observation;
  bool consider_spare = false;
};
struct WorkTicket {
  uint64_t task_id = 0, claim_generation = 0, decision_revision = 0;
};
struct ReplicaWork {
  enum Kind : unsigned {
    Seal,
    Repair,
    Trim,
    Delete,
    Fence,
    InspectCreation,
    CheckChunk,
    Install,
    Cleanup,
    VerifyTail,
    Count
  };
  static constexpr std::array<std::string_view, Count> kNames{"seal",    "repair",           "trim",        "delete",
                                                              "fence",   "inspect_creation", "check_chunk", "install",
                                                              "cleanup", "verify_tail"};
  Kind Operation() const {
    if (const auto* del = std::get_if<DeleteWork>(&action)) return del->creation_tag ? InspectCreation : Delete;
    if (std::holds_alternative<RepairWork>(action)) return Repair;
    if (std::holds_alternative<SealWork>(action)) return Seal;
    if (std::holds_alternative<FenceWork>(action)) return Fence;
    if (std::holds_alternative<CheckChunkWork>(action)) return CheckChunk;
    if (std::holds_alternative<InstallWork>(action)) return Install;
    if (std::holds_alternative<CleanupWork>(action)) return Cleanup;
    if (std::holds_alternative<VerifyTailWork>(action)) return VerifyTail;
    return Trim;
  }
  WorkTicket ticket;
  BlobId blob{};
  ReplicaWorkTarget target;
  std::variant<SealWork, RepairWork, TrimDecision, DeleteWork, FenceWork, CheckChunkWork, InstallWork, CleanupWork,
               VerifyTailWork>
      action;
};
struct UnitWorkReceipt {
  ReplicaWorkTarget target;
  uint64_t decision_revision = 0, physical_end = 0;
  bool durable = false;
  bool absent = false;        // Delete verified this planned instance is absent.
  uint64_t creation_tag = 0;  // Echoed only by successful conditional discovery.
};
using WorkEvidence = std::variant<std::monostate, ReplicaObservation, FenceReceipt, UnitWorkReceipt, ChunkProbe,
                                  InstallTargetUnavailable, ResolutionFailed, VerifiedTail>;

// Inbound MS calls from CS and maintenance workers. Liveness remains on the existing heartbeat.
class MaintenanceClient {
 public:
  virtual ~MaintenanceClient() = default;
  virtual Status Heartbeat(const Call&, const DiskSession&) = 0;
  virtual Status ReportReplicaState(const Call&, const DiskSession&, uint64_t report_sn,
                                    std::span<const ReplicaObservation>, uint64_t& accepted_sn) = 0;
  virtual Status GetDiskRepairTopology(const Call&, uint64_t unit_id, const kytestore::ChunkServerTarget&,
                                       RepairView&) = 0;
  // Replays coalesce while the disk is staging against the same sealed instance.
  virtual Status WatchInstallation(const Call&, uint64_t unit_id, const kytestore::ChunkServerTarget&, uint64_t old_uid,
                                   const ReplicaRevisions&) = 0;
  virtual Status GetRepairTopology(const Call&, uint64_t chunk_id, uint16_t target_slot,
                                   const std::optional<ReplicaRevisions>& known, RepairView&) = 0;
  virtual Status RecordChunkTrim(const Mutation&, uint64_t chunk_id, uint64_t seal_revision,
                                 std::span<const DiscardedPages>, TrimDecision&) = 0;
  virtual Status ClaimWork(const Call&, std::string_view worker, uint32_t limit, std::vector<ReplicaWork>&) = 0;
  // A report is adopted only if the claim, decision and observed instance still match.
  virtual Status ReportWork(const Call&, const WorkTicket&, const ReplicaWorkTarget&, const Status& execution,
                            const WorkEvidence&) = 0;
};

struct InventoryPage {
  uint64_t scan_generation = 0;
  std::vector<ReplicaObservation> replicas;
  std::optional<uint64_t> next_after_chunk_id;  // Absent only on the final page.
};

// Outbound MS-to-CS operations. Existing CS methods serve Seal, Trim and Delete.
class ReplicaInspectionClient {
 public:
  virtual ~ReplicaInspectionClient() = default;
  virtual Status FenceTail(const Call&, const FenceRequest&, FenceReceipt&) = 0;
  virtual Status ListReplicaInventory(const Call&, const DiskSession&, uint64_t scan_generation,
                                      std::optional<uint64_t> after_chunk_id, uint32_t limit, InventoryPage&) = 0;
};
}  // namespace kyte::meta
