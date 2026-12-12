#pragma once

#include <string_view>

#include "metaserver/types.h"

namespace kyte::meta {
// The catalog can be used and tested without a writer, a placement provider or a CS.
// Input views are borrowed for the call. Successful output objects own their data.
class BlobCatalog {
 public:
  virtual ~BlobCatalog() = default;
  // Allocate one cluster-local SDK issuer. Retrying a lost reply reserves a fresh, disjoint sequence space.
  virtual Status AcquireOperationIssuer(const Call&, uint64_t& issuer) = 0;
  virtual Status CreateBlob(const Mutation&, const kytestore::BlobCreateOptions&, BlobId& id) = 0;
  // Resolve the original arguments. NotFound is an observation at the current read version.
  virtual Status ResolveCreate(const Mutation&, const kytestore::BlobCreateOptions&, BlobId& id) = 0;
  virtual Status LookupBlobId(const Call&, std::string_view name, BlobId& id,
                              uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID) = 0;
  virtual Status CreateNamespace(const Mutation&, uint16_t id, std::string_view name, std::string_view description) = 0;
  virtual Status RenameNamespace(const Mutation&, uint16_t id, std::string_view name) = 0;
  virtual Status SoftDeleteNamespace(const Mutation&, uint16_t id) = 0;
  virtual Status ListNamespaces(const Call&, uint16_t after_id, uint32_t limit, kytestore::NamespacePage&) = 0;
  virtual Status ReadNamespaceUsage(const Call&, uint16_t ns, uint64_t after, NamespaceUsagePage&) = 0;
  virtual Status HardLinkBlob(const Mutation&, BlobId, std::string_view new_name) = 0;
  virtual Status RenameBlob(const Mutation&, BlobId, std::string_view old_name, std::string_view new_name, RenameMode,
                            Decision<std::monostate>&) = 0;
  virtual Status UnlinkBlob(const Mutation&, BlobId, std::string_view name, Decision<std::monostate>&) = 0;
  virtual Status ListBlobs(const Call&, std::string_view prefix, std::string_view after_name, uint32_t limit,
                           kytestore::BlobListPage&, uint16_t namespace_id = KYTESTORE_DEFAULT_NAMESPACE_ID) = 0;
  virtual Status ListBlobNames(const Call&, BlobId, std::string_view after_name, uint32_t limit,
                               kytestore::BlobNamePage&) = 0;
  virtual Status DeleteBlob(const Mutation&, BlobId, Decision<std::monostate>&) = 0;
};

// SDK-facing MS contract. Physical CS creation starts only after a placement decision.
// Ordinary data reads and appends do not have a method on this interface.
class BlobMetadataClient : public BlobCatalog {
 public:
  virtual Status CreateSession(const Mutation&, std::string_view client_instance, SessionLease&) = 0;
  // The returned lease authorizes the caller to extend only this Blob writer's local deadline.
  virtual Status RenewSession(const Call&, BlobId, uint64_t session_id, uint64_t renew_sn, SessionLease&) = 0;
  virtual Status CloseSession(const Mutation&, uint64_t session_id) = 0;

  // Returns one complete, committed snapshot of all readable groups.
  virtual Status OpenRead(const Call&, BlobId, BlobReadMap&) = 0;
  // A matching hint coalesces into one durable inspection. Only MS observations can change routes.
  virtual Status RequestChunkCheck(const Call&, const ChunkCheckHint&) = 0;
  virtual Status StatBlob(const Call&, BlobId, BlobState&) = 0;
  // OutOfRange also returns the current first_valid_offset and map_version in view.state.
  virtual Status GetChunks(const Call&, BlobId, const ChunkRange&, ReadView& view) = 0;

  virtual Status OpenWrite(const Mutation&, BlobId, uint64_t session_id, Decision<WriteView>&) = 0;
  virtual Status CheckinChunk(const Call&, const WriterPosition&, const TailProgress&, uint64_t& checkin_end) = 0;
  // Return the writer's private placement for a whole group. Its physical units can now be created.
  virtual Status PrepareChunkGroup(const Mutation&, const PrepareChunkGroupRequest&, PreparedChunkGroup&) = 0;
  // Bind the staged units and publish the successor and the adopted predecessor boundary in one transaction.
  virtual Status CommitChunkGroup(const Mutation&, const CommitChunkGroupRequest&, CommittedChunkGroup&) = 0;
  virtual Status SyncWriter(const Mutation&, const WriterProgress&, uint64_t end, Decision<PublishedEnd>&) = 0;
  // Revalidate the published EOF against the current writer epoch and active Group.
  virtual Status ConfirmSync(const Call&, const WriterPosition&, const std::optional<ChunkKey>&, uint64_t end,
                             PublishedEnd&) = 0;
  virtual Status CloseWriter(const Mutation&, const WriterProgress&, Decision<AdoptedEnd>&) = 0;

  virtual Status GetTailCutGuard(const Call&, BlobId, TailCutGuard&) = 0;
  virtual Status TruncateBlob(const Mutation&, BlobId, uint64_t new_length, TailCutGuard, Decision<AdoptedEnd>&) = 0;
  virtual Status FTruncateBlob(const Mutation&, BlobId, uint64_t before_offset, Decision<RetainedStart>&) = 0;
  virtual Status QueryOperation(const Call&, const OperationQuery&, OperationState&) = 0;
};
}  // namespace kyte::meta
