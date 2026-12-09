#pragma once

#include <cstring>

#include "metaserver/types.h"

namespace kyte::meta {
class BlobValidation {
 public:
  static bool ValidRenameMode(RenameMode mode) noexcept {
    return mode == RenameMode::NoReplace || mode == RenameMode::ReplaceExisting;
  }
  static bool ValidName(kytestore_blob_string_view_t name) noexcept {
    return name.data && name.size && name.size <= KYTESTORE_BLOB_NAME_MAX_BYTES &&
           !std::memchr(name.data, '\0', name.size);
  }
  static bool ValidNamespaceName(std::string_view name) noexcept {
    return !name.empty() && name.size() <= KYTESTORE_NAMESPACE_NAME_MAX && name.find(char{0}) == name.npos;
  }
  static bool ValidNamespaceDescription(std::string_view text) noexcept {
    return text.size() <= KYTESTORE_NAMESPACE_DESCRIPTION_MAX && text.find(char{0}) == text.npos;
  }
  static bool ValidListing(std::string_view prefix, std::string_view after, uint32_t limit) noexcept {
    return limit && limit <= KYTESTORE_BLOB_NAME_PAGE_MAX &&
           (prefix.empty() || ValidName({prefix.data(), prefix.size()})) &&
           (after.empty() || (ValidName({after.data(), after.size()}) && after.starts_with(prefix)));
  }
  static bool InNamespace(kytestore::BlobId id, uint16_t ns) noexcept {
    return kytestore_blob_namespace_id(id) == ns && (id.low & kytestore::kMaxBlobSequence);
  }
  static constexpr bool ValidId(kytestore::BlobId id) noexcept { return id.high && id.low; }

  static constexpr bool IsEc(ReplicaType type) noexcept {
    return type == ReplicaType::EcAw || type == ReplicaType::EcUaw;
  }
  // UAW layout 2 derives the live redo window from the stripe geometry. Aligned EC retains layout 1.
  static constexpr uint32_t EcLayoutVersion(ReplicaType type) noexcept { return type == ReplicaType::EcUaw ? 2 : 1; }
  static constexpr uint16_t ResolveReplicaCount(ReplicaType type, uint16_t count) noexcept {
    return type == ReplicaType::Replica && !count ? KYTESTORE_BLOB_DEFAULT_REPLICA_COUNT : count;
  }
  // Only Create accepts an omitted replication factor. Published routes carry the resolved count.
  static constexpr unsigned Slots(ReplicaType type, kytestore::EcLayout e, uint16_t replica_count) noexcept {
    if (IsEc(type) && !replica_count) return e.data_units + e.parity_units * (type == ReplicaType::EcUaw ? 2U : 1U);
    if (type == ReplicaType::Replica && !e.data_units && !e.parity_units && !e.stripe_size_bytes &&
        replica_count <= ReadMapInfo::kMaxSlots)
      return replica_count;
    return 0;
  }
  // Group-relative logical EOF translated to a replicated or full-stripe unit EOF.
  static constexpr uint64_t FormalEnd(const ChunkPlan& p, uint64_t end) noexcept {
    return IsEc(p.replica_type) ? end / p.ec.data_units : end;
  }
  // UAW data, parity and redo units have distinct physical ends at the same Blob EOF.
  static uint64_t SealedUnitEnd(const SealedChunk& chunk, size_t slot) {
    return chunk.uaw ? chunk.uaw->units.at(slot).valid_end : FormalEnd(chunk.plan, chunk.seal_length);
  }
  static constexpr kytestore::EcLayout Layout(kytestore::ReplicaType type, kytestore::EcLayout e) {
    if (!IsEc(type)) return e;
    if (!e.data_units && !e.parity_units) {
      e.data_units = 8;
      e.parity_units = 3;
    }
    if (!e.stripe_size_bytes) e.stripe_size_bytes = uint32_t(e.data_units) * 65536;
    return e;
  }
  static bool SameLayout(kytestore::EcLayout a, kytestore::EcLayout b) noexcept {
    return a.data_units == b.data_units && a.parity_units == b.parity_units &&
           a.stripe_size_bytes == b.stripe_size_bytes;
  }
  static constexpr bool ValidEc(kytestore::EcLayout e, ReplicaType type = ReplicaType::EcUaw) noexcept {
    return e.data_units >= 2 && e.parity_units && e.parity_units <= e.data_units && IsEc(type) &&
           Slots(type, e, 0) <= ReadMapInfo::kMaxSlots && e.stripe_size_bytes && e.stripe_size_bytes <= (16U << 20) &&
           e.stripe_size_bytes % e.data_units == 0;
  }
  static Status ValidatePlan(const ChunkPlan&);
  static Status ValidatePlan(const ChunkPlan& plan, const BlobState& blob) {
    if (plan.replica_type != blob.replica_type || plan.replica_count != blob.replica_count ||
        !SameLayout(plan.ec, blob.ec))
      return {KYTESTORE_PROTOCOL_ERROR, "group differs from Blob redundancy policy"};
    return ValidatePlan(plan);
  }
  // Both the caller and the catalog apply the same binary-name and placement policy.
  static kytestore_status_t ValidateCreate(const kytestore_blob_create_options_t& options, bool uaw = true) noexcept {
    if (!ValidName(options.blob_name) || !options.capacity_bytes) return KYTESTORE_INVALID_ARGUMENT;
    if (options.capacity_bytes > KYTESTORE_BLOB_MAX_CAPACITY_BYTES) return KYTESTORE_OUT_OF_RANGE;
    switch (options.replica_type) {
      case KYTESTORE_REPLICA:
        return Slots(ReplicaType::Replica, options.ec, ResolveReplicaCount(ReplicaType::Replica, options.replica_count))
                   ? KYTESTORE_OK
                   : KYTESTORE_INVALID_ARGUMENT;
      case KYTESTORE_EC_AW:
      case KYTESTORE_EC_UAW: {
        const auto type = static_cast<ReplicaType>(options.replica_type);
        auto e = Layout(type, options.ec);
        if (options.replica_count || !ValidEc(e, type)) return KYTESTORE_INVALID_ARGUMENT;
        return (type == ReplicaType::EcAw || uaw) ? KYTESTORE_OK : KYTESTORE_UNSUPPORTED;
      }
      default:
        return KYTESTORE_INVALID_ARGUMENT;
    }
  }
  static kytestore_status_t ValidateCreate(const kytestore::BlobCreateOptions& options, bool uaw = true) noexcept {
    return ValidateCreate(kytestore_blob_create_options_t{options.capacity_bytes,
                                                          static_cast<uint16_t>(options.replica_type),
                                                          {options.blob_name.data(), options.blob_name.size()},
                                                          options.ec,
                                                          options.replica_count,
                                                          options.expected_blob_size_bytes},
                          uaw);
  }
};
}  // namespace kyte::meta
