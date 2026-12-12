#pragma once
#include "metastore/fdb/catalog_transaction.h"
namespace kyte::metastore::fdb {
class Catalog : public MetadataStore {
 public:
  static constexpr std::string_view kSchemaVersion = "3";  // Names are keyed by business namespace.
  Catalog(uint64_t cluster_id, std::string scope, const std::string& file, unsigned timeout, bool live)
      : cluster_id_(cluster_id),
        database_(file, scope, "ms", kSchemaVersion, timeout),
        prefix_(ReceiptLayout::ClusterPrefix(live ? database_.prefix() : std::move(scope), cluster_id)),
        live_(live) {
    model_.ready = ReadyIndex::Window;
    model_.prefetch = true;
    model_.bulk_window = true;
  }
  Status ApplySchema() override { return Convert(database_.Schema(true)); }
  Status CheckSchema() override { return Convert(database_.Schema(false)); }
  std::optional<Status> TryCreateBlob(const Call& call, const BlobCreateRows& rows) override {
    return CreateWithIssuer(call, rows);
  }
  Status Run(const Call& call, bool write, const std::function<Status(Transaction&)>& fn) override {
    return Execute(call, write ? Access::Write : Access::Read, fn);
  }
  Status RunWorkClaim(const Call& call, const std::function<Status(Transaction&)>& fn) override {
    return Execute(call, Access::ClaimWork, fn);
  }
  Status RunWorkResult(const Call& call, const std::function<Status(Transaction&)>& fn) override {
    return Execute(call, Access::WorkResult, fn);
  }
  template <typename Action>
  Status Execute(const Call& call, Access access, const Action& fn, int64_t read_version = 0,
                 int64_t* committed_version = nullptr, bool schema_verified_at_version = false) {
    if (call.cluster_id != cluster_id_) return {KYTESTORE_CLUSTER_MISMATCH, "wrong FDB catalog cluster"};
    if (!call.timeout_us) return {KYTESTORE_DEADLINE_EXCEEDED, "expired FDB catalog call"};
    try {
      auto tx = database_.Begin(call.timeout_us);
      auto* handle = tx.get();
      if (current_stage) ++current_stage->transactions;
      if (read_version > 0) fdb_transaction_set_read_version(handle, read_version);
      Database::Future schema(nullptr, fdb_future_destroy);
      if (live_) {
        if (schema_verified_at_version && read_version > 0)
          database_.ProtectSchema(handle);
        else
          schema = database_.Verify(handle);
      }
      FdbBatch batch(handle, call, prefix_, model_, access, live_ ? &database_ : nullptr);
      auto s = fn(batch);
      if (schema) database_.CheckSchema(schema);
      if (s.ok() && Writable(access)) {
        batch.Commit();
        if (committed_version && fdb_transaction_get_committed_version(handle, committed_version))
          *committed_version = 0;
        batch.TakeRemovalLog().Write(call, false);
      }
      return s;
    } catch (const Failure& error) {
      return Convert(error.status);
    } catch (const StoreFailure& error) {
      return error.status;
    }
  }
  Status ReserveIds(const Call& call, IdKind kind, uint64_t count, IdRange& out) override {
    // Concurrent MS allocators may refill the same counter. Retry only definite conflicts, before any
    // IDs have been exposed. An unknown commit never makes its range available to the caller.
    auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(call.timeout_us);
    Call attempt = call;
    out = {};
    while (attempt.timeout_us) {
      IdRange reserved;
      auto s = Run(attempt, true, [&](Transaction& tx) { return tx.ReserveIds(kind, count, reserved); });
      if (s.ok()) out = reserved;
      if (s.code != KYTESTORE_BUSY || s.cause_code != KYTESTORE_CONFLICT) return s;
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      auto left = std::chrono::duration_cast<std::chrono::microseconds>(deadline - std::chrono::steady_clock::now());
      attempt.timeout_us = std::max<int64_t>(0, left.count());
    }
    return {KYTESTORE_BUSY, "FDB allocator deadline", KYTESTORE_CONFLICT};
  }

 protected:
  static Status Convert(const Result& r) {
    return {static_cast<kytestore_status_t>(r.code), r.message, static_cast<kytestore_status_t>(r.cause)};
  }
  struct IssuerBoundary {
    uint64_t name_owner;     // Business namespace whose name interval this snapshot certifies.
    uint64_t issuer;         // Only receipts for this cluster-local issuer are covered.
    int64_t version;         // FDB snapshot at which the last key was observed.
    FdbBatch::BlobGap ids;   // Full Blob IDs without a Blob or any alias at this same version.
    std::string last;        // Largest unsigned big-endian sequence suffix, empty for a new issuer.
    std::string name_begin;  // Inclusive lower name of a proven empty interval at version.
    std::string name_end;    // Exclusive occupied successor, empty if the interval reaches the namespace end.
    std::chrono::steady_clock::time_point expires;  // Monotonic expiry, within the native transaction history window.
  };
  std::optional<Status> CreateWithIssuer(const Call& call, const BlobCreateRows& rows) {
    const auto& operation = rows.operation.first;
    // Interleaved namespaces have disjoint owner gaps. Keep their samples in separate
    // slots when possible. Receipt keys and their conflict ranges remain cluster-wide.
    const auto slot_key = kytestore::SplitMix64::Mix(operation.index) + rows.name.first.owner;
    auto& slot = issuers_[slot_key % issuers_.size()];
    const auto now = std::chrono::steady_clock::now();
    auto bound = std::atomic_load(&slot);
    const auto id = rows.blob.first.owner;
    if (bound && (bound->issuer != operation.index || bound->expires <= now || !bound->ids.Contains(id))) bound.reset();
    const auto pinned = bound ? bound->version : 0;
    bool collision = false;
    auto status = Execute(
        call, Access::Write,
        [&](FdbBatch& tx) -> Status {
          if (!bound) {
            auto [version, ids, last, next] = tx.ReadCreateBoundary(operation.index, rows.name.first, id);
            bound = std::make_shared<IssuerBoundary>(IssuerBoundary{rows.name.first.owner, operation.index, version,
                                                                    ids, std::move(last), rows.name.first.name,
                                                                    std::move(next), now + std::chrono::seconds(2)});
          }
          if (!bound->ids.Contains(id)) {
            // Resolve an earlier receipt or an occupied name before reporting a damaged allocator.
            collision = true;
            return {};
          }
          const auto encoded = RowCodec::Key(operation);
          // Concurrent RPCs can arrive out of sequence. Below the observed boundary, a key-only selector
          // distinguishes a hole from a replay without loading the receipt value. Fence the same key at commit.
          if (operation.name == bound->last || (operation.name < bound->last && tx.ReceiptKeyExists(encoded))) {
            collision = true;
            return {};
          }
          // The receipt was absent at exactly this read version. Fence this one key, including changes by
          // another MS after our sample. Use the independent name proof only at that same native version.
          tx.Protect(encoded);
          const auto& name = rows.name.first;
          if (name.owner == bound->name_owner && name.name >= bound->name_begin &&
              (bound->name_end.empty() || name.name < bound->name_end)) {
            // A concurrent link, rename or Create writing this exact name aborts the whole four-row commit.
            tx.Protect(RowCodec::Key(name));
            if (current_stage) ++current_stage->certified_creates;
          } else {
            collision = tx.Find(name) != nullptr;
          }
          if (!collision) {
            if (current_stage) ++current_stage->issuer_creates;
            tx.ProtectBlobOwner(id);
            tx.InsertBlob(rows, true);
          }
          return {};
        },
        pinned, nullptr, pinned > 0);
    // Cache only after validating the schema at this version. Warm commits fence the marker,
    // receipt, name and Blob owner. A no-write collision resolves at a fresh read version.
    if (!pinned && status.ok() && bound) std::atomic_store(&slot, bound);
    // Only a definite abort or a historical hit can enter the checked transaction. An uncertain commit escapes.
    if ((status.ok() && collision) || status.code == KYTESTORE_BUSY) return std::nullopt;
    return status;
  }

  uint64_t cluster_id_;  // Physical cluster served by this adapter.
  Database database_;    // Owns the native handle and the shared catalog clock.
  std::string prefix_;   // Versioned physical cluster prefix for all catalog rows.
  bool live_;            // Validate the provisioned schema and read the committed clock on service calls.
  FdbModel model_;       // Physical read and task discovery policy within this adapter.
  std::array<std::shared_ptr<const IssuerBoundary>, 256> issuers_{};  // Fixed-size cache of fenced issuer boundaries.
};
}  // namespace kyte::metastore::fdb
