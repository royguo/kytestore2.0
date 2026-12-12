#include <cassert>
#include <map>
#include <string>
#include <vector>

#include "metastore/fdb/catalog.h"

// This process implements only the C calls used by the insert-only tests below. FdbBatch stages
// writes until commit. Keep every committed image so a cached proof really reads an older version.
using Image = std::map<std::string, std::string>;
struct FDB_database {
  // Indexed by read version. Version 1 contains a freshly initialized catalog.
  std::vector<Image> images{{}, {{"mock/ms/schema", std::string(kyte::metastore::fdb::Catalog::kSchemaVersion)}}};
  std::map<std::string, int64_t> changed;  // Last write version per key, including identical writes.
};
struct FDB_transaction {
  FDBDatabase* db;                                         // Borrowed from the enclosing Catalog.
  int64_t version;                                         // Pinned read version, independent of subsequent commits.
  Image writes;                                            // Pending sets, applied together after conflict detection.
  std::vector<std::pair<std::string, std::string>> reads;  // Half-open conflict ranges.
  const Image& Snapshot() const { return db->images.at(version); }
};
struct FDB_future {
  std::string bytes;     // Owned key or value, valid until the future is destroyed.
  bool present = false;  // Distinguishes a missing key from an empty value.
  int64_t version = 0;   // Read version for get_read_version.
  int error = 0;         // FDB completion status, including not_committed.
};
static std::string Copy(const uint8_t* p, int n) { return {reinterpret_cast<const char*>(p), size_t(n)}; }

extern "C" {
int fdb_setup_network() { return 0; }
int fdb_run_network() { return 0; }
int fdb_stop_network() { return 0; }
int fdb_create_database(const char*, FDBDatabase** db) {
  *db = new FDBDatabase;
  return 0;
}
void fdb_database_destroy(FDBDatabase* db) { delete db; }
int fdb_database_create_transaction(FDBDatabase* db, FDBTransaction** out) {
  *out = new FDBTransaction{db, int64_t(db->images.size() - 1)};
  return 0;
}
void fdb_transaction_destroy(FDBTransaction* tx) { delete tx; }
int fdb_transaction_set_option(FDBTransaction*, FDBTransactionOption option, const uint8_t*, int) {
  assert(option == FDB_TR_OPTION_TIMEOUT);
  return 0;
}
void fdb_transaction_set_read_version(FDBTransaction* tx, int64_t version) { tx->version = version; }
FDBFuture* fdb_transaction_get_read_version(FDBTransaction* tx) { return new FDBFuture{.version = tx->version}; }
int fdb_transaction_add_conflict_range(FDBTransaction* tx, const uint8_t* lo, int l, const uint8_t* hi, int h,
                                       FDBConflictRangeType kind) {
  assert(kind == FDB_CONFLICT_RANGE_TYPE_READ);
  tx->reads.emplace_back(Copy(lo, l), Copy(hi, h));
  return 0;
}
FDBFuture* fdb_transaction_get(FDBTransaction* tx, const uint8_t* data, int n, int snapshot) {
  const auto key = Copy(data, n);
  if (!snapshot) tx->reads.emplace_back(key, key + char(0));
  auto it = tx->Snapshot().find(key);
  return it == tx->Snapshot().end() ? new FDBFuture : new FDBFuture{it->second, true};
}
FDBFuture* fdb_transaction_get_key(FDBTransaction* tx, const uint8_t* data, int n, int equal, int offset,
                                   int snapshot) {
  assert(snapshot && !equal && (offset == 0 || offset == 1));
  const auto& image = tx->Snapshot();
  auto it = image.lower_bound(Copy(data, n));
  if (!offset) {
    if (it == image.begin()) return new FDBFuture;
    --it;
  }
  return new FDBFuture{it == image.end() ? "\xff" : it->first};
}
void fdb_transaction_set(FDBTransaction* tx, const uint8_t* k, int n, const uint8_t* v, int m) {
  tx->writes[Copy(k, n)] = Copy(v, m);
}
FDBFuture* fdb_transaction_commit(FDBTransaction* tx) {
  if (tx->writes.empty()) return new FDBFuture;
  auto& db = *tx->db;
  for (const auto& [lo, hi] : tx->reads) {
    for (auto it = db.changed.lower_bound(lo); it != db.changed.end() && it->first < hi; ++it)
      if (it->second > tx->version) return new FDBFuture{.error = 1020};  // not_committed
  }
  auto next = db.images.back();
  for (const auto& [key, value] : tx->writes) {
    next[key] = value;
    db.changed[key] = db.images.size();
  }
  db.images.push_back(std::move(next));
  return new FDBFuture;
}
int fdb_future_block_until_ready(FDBFuture*) { return 0; }
int fdb_future_get_error(FDBFuture* f) { return f->error; }
void fdb_future_destroy(FDBFuture* f) { delete f; }
int fdb_future_get_int64(FDBFuture* f, int64_t* out) {
  *out = f->version;
  return 0;
}
int fdb_future_get_key(FDBFuture* f, const uint8_t** out, int* n) {
  *out = reinterpret_cast<const uint8_t*>(f->bytes.data());
  *n = f->bytes.size();
  return 0;
}
int fdb_future_get_value(FDBFuture* f, int* found, const uint8_t** out, int* n) {
  *found = f->present;
  return fdb_future_get_key(f, out, n);
}
}

namespace kytestore::tests::fdb_blob_guard {
using namespace kyte::meta;
using namespace kyte::metastore::fdb;
static constexpr Call call{7, 1'000'000};
static uint64_t Id(uint64_t ns, uint64_t sequence) { return ns << KYTESTORE_BLOB_SEQUENCE_BITS | sequence; }

static BlobCreateRows Create(uint64_t id, std::string name) {
  BlobRecord record;
  record.state.blob = {call.cluster_id, id};
  record.state.capacity_bytes = 8192;
  OperationRecord op{MutationMethod::CreateBlob, {}, CompletedOperation{{}, record.state.blob}};
  return {{StoreKey::Operation(0, {1, id & kMaxBlobSequence}), op},
          {{Table::Name, id >> KYTESTORE_BLOB_SEQUENCE_BITS, 0, name}, id},
          {{Table::Blob, id}, record},
          {{Table::Alias, id, 0, name}, id}};
}

static void RejectCollision(Catalog& store, const BlobCreateRows& rows) {
  assert(!store.TryCreateBlob(call, rows));  // Ask MS to retry against the current snapshot.
  auto status = store.Run(call, true, [&](Transaction& tx) -> Status {
    assert(tx.InsertIfAbsent(rows.operation.first, rows.operation.second));
    assert(tx.InsertIfAbsent(rows.name.first, rows.name.second));
    tx.InsertNew({rows.blob, rows.alias});
    return {};
  });
  assert(status.code == KYTESTORE_CORRUPTION);
  std::optional<StoreRow> found;
  assert(store.ReadOne(call, rows.name.first, found).ok() && !found);
  assert(store.ReadOne(call, rows.operation.first, found).ok() && !found);
}

static void Creation() {
  Catalog store(call.cluster_id, "mock", "", 3, true);
  // A pre-existing owner bounds the gap. Subsequent insertions inside it must invalidate
  // only their own IDs, even if an orphaned alias has a different name.
  assert(store
             .Run(call, true,
                  [](Transaction& tx) -> Status {
                    tx.Put({Table::Alias, Id(1, 5), 0, "prior"}, Id(1, 5));
                    return {};
                  })
             .ok());
  assert(store.TryCreateBlob(call, Create(Id(1, 1), "a")).value().ok());
  assert(store
             .Run(call, true,
                  [](Transaction& tx) -> Status {
                    tx.Put({Table::Alias, Id(1, 3), 0, "other"}, Id(1, 3));
                    tx.Put({Table::Blob, Id(1, 4)}, BlobRecord{});
                    return {};
                  })
             .ok());
  IoCounters io;
  current_stage = &io;
  assert(store.TryCreateBlob(call, Create(Id(1, 2), "b")).value().ok());
  assert(io.ranges == 0 && io.gets == 0);
  RejectCollision(store, Create(Id(1, 3), "c"));
  RejectCollision(store, Create(Id(1, 4), "d"));
  assert(io.conflicts == 2);
  RejectCollision(store, Create(Id(1, 5), "e"));
  assert(io.conflicts == 2);  // Already occupied at the probe version, no speculative commit.
  current_stage = nullptr;
  const auto clear = Create(Id(1, 6), "f");
  assert(store
             .Run(call, true,
                  [&](Transaction& tx) -> Status {
                    tx.InsertNew({clear.blob, clear.alias});
                    return {};
                  })
             .ok());
}

static void AlternatingNamespaces() {
  Catalog store(call.cluster_id, "mock", "", 3, true);
  // The same SDK alternates between two populated namespaces. Each has its own name
  // and owner gap, but operation IDs are still unique across both namespaces.
  assert(store.TryCreateBlob(call, Create(Id(2, 1), "a")).value().ok());
  assert(store.TryCreateBlob(call, Create(Id(1, 2), "a")).value().ok());
  IoCounters io;
  current_stage = &io;
  const auto right = Create(Id(2, 3), "b");
  assert(store.TryCreateBlob(call, right).value().ok());
  assert(store.TryCreateBlob(call, Create(Id(1, 4), "b")).value().ok());
  assert(!io.ranges && !io.gets && io.commits == 2);
  auto replay = Create(Id(1, 5), "c");
  replay.operation = right.operation;
  assert(!store.TryCreateBlob(call, replay) && io.conflicts == 1);
  current_stage = nullptr;
}

static void Reservations() {
  Catalog store(call.cluster_id, "mock", "", 3, true);
  IdRange ids;
  assert(store.ReserveIds(call, IdKind::Blob, 3, ids).ok());
  assert(store
             .Run(call, true,
                  [](Transaction& tx) -> Status {
                    tx.Put({Table::Blob, Id(1, 12)}, BlobRecord{});
                    tx.Put({Table::Alias, Id(UINT16_MAX, 9), 0, "tail"}, Id(UINT16_MAX, 9));
                    return {};
                  })
             .ok());
  assert(store.ReserveIds(call, IdKind::Blob, 6, ids).code == KYTESTORE_CORRUPTION && !ids.remaining && !ids.last);
  assert(store.ReserveIds(call, IdKind::Task, 9, ids).ok());
  assert(store.ReserveIds(call, IdKind::Blob, 5, ids).ok() && ids.last == 8);
  // Old rows in many namespaces consume the advisory probe budget. Publication still checks
  // a candidate outside that budget and refuses the previously unseen alias at sequence 9.
  assert(store
             .Run(call, true,
                  [](Transaction& tx) -> Status {
                    for (uint64_t ns = 2; ns <= 20; ++ns) tx.Put({Table::Blob, Id(ns, 1)}, BlobRecord{});
                    return {};
                  })
             .ok());
  IoCounters io;
  current_stage = &io;
  assert(store.ReserveIds(call, IdKind::Blob, 1, ids).ok() && ids.last == 9);
  current_stage = nullptr;
  assert(io.ranges == 16);
  RejectCollision(store, Create(Id(UINT16_MAX, 9), "new"));
}
}  // namespace kytestore::tests::fdb_blob_guard

int main() {
  kytestore::tests::fdb_blob_guard::Creation();
  kytestore::tests::fdb_blob_guard::AlternatingNamespaces();
  kytestore::tests::fdb_blob_guard::Reservations();
}
