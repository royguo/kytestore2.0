#include <optional>
#include <stdexcept>

#include "catalog.h"

namespace kytestore_rocksdb::test {
// Secondary open and catch-up read the WAL synchronously on the calling thread. Leave background I/O untouched.
static thread_local std::optional<kytestore::BlobId> capture;
static thread_local kytestore_blob_handle_t* wal;
static thread_local unsigned timeouts;

extern "C" decltype(kytestore_blob_open) __real_kytestore_blob_open;
extern "C" decltype(kytestore_blob_pread_with_timeout) __real_kytestore_blob_pread_with_timeout;
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_open(kytestore_blob_client_t* client, kytestore_blob_id_t id,
                                                              uint32_t mode, kytestore_blob_handle_t** handle) {
  auto status = __real_kytestore_blob_open(client, id, mode, handle);
  if (status.code == KYTESTORE_OK && capture && SameId(id, *capture)) wal = *handle;
  return status;
}
extern "C" kytestore_blob_status_t __wrap_kytestore_blob_pread_with_timeout(kytestore_blob_handle_t* handle,
                                                                            uint64_t offset, void* buffer, size_t len,
                                                                            size_t* done, uint32_t timeout,
                                                                            kytestore_blob_completion_t cb) {
  if (timeouts && handle == wal) {
    --timeouts;
    *done = 0;
    return {KYTESTORE_IO_TIMEOUT, KYTESTORE_OK};
  }
  return __real_kytestore_blob_pread_with_timeout(handle, offset, buffer, len, done, timeout, cb);
}

static void Check(const rocksdb::Status& status) {
  if (!status.ok()) throw std::runtime_error(status.ToString());
}
static void Require(bool condition, const char* message) {
  if (!condition) throw std::runtime_error(message);
}
static void CheckTimeout(const rocksdb::Status& status) {
  Require(!timeouts, "missing WAL read");
  if (!status.IsIOError() || status.ToString().find("io_timeout") == std::string::npos)
    throw std::runtime_error("expected WAL timeout, got " + status.ToString());
}
static void CheckMarker(rocksdb::DB& db, const std::string& expected, uint64_t sequence) {
  std::string value;
  Check(db.Get({}, "marker", &value));
  if (value != expected || db.GetLatestSequenceNumber() != sequence)
    throw std::runtime_error("expected " + expected + " at " + std::to_string(sequence) + ", got " + value + " at " +
                             std::to_string(db.GetLatestSequenceNumber()));
}
static kytestore::BlobId ActiveWal(const Connection& connection) {
  Catalog catalog;
  Check(catalog.Connect(connection));
  std::vector<kytestore::BlobBinding> files;
  Check(catalog.List("files/", &files));
  for (const auto& file : files) {
    if (file.name.ends_with(".log")) return file.id;
  }
  throw std::runtime_error("no WAL in new database");
}

static void Run(const Connection& connection, const std::string& logs) {
  std::unique_ptr<Database> primary, secondary, healthy;
  Check(Database::Open({connection, Mode::Primary, logs + "/primary", true, true}, &primary));
  rocksdb::WriteOptions sync;
  sync.sync = true;
  Check(primary->db().Put(sync, "marker", "v1"));

  // Capture only this Secondary's handle. A failed initial read must still fail Open.
  OpenOptions options{connection, Mode::Secondary, logs + "/secondary"};
  capture = ActiveWal(connection);
  timeouts = 1;
  CheckTimeout(Database::Open(options, &secondary));
  Require(!secondary, "failed open published a Secondary");
  wal = nullptr;
  Check(Database::Open(options, &secondary));
  capture.reset();
  Check(Database::Open({connection, Mode::Secondary, logs + "/healthy"}, &healthy));
  auto& db = secondary->db();
  CheckMarker(db, "v1", 1);
  std::unique_ptr<rocksdb::Iterator> held(db.NewIterator({}));
  held->Seek("marker");
  Check(held->status());

  Check(primary->db().Put(sync, "marker", "v2"));
  timeouts = 1;
  Check(db.TryCatchUpWithPrimary());
  Require(!timeouts, "missed the active WAL");
  CheckMarker(db, "v2", 2);

  Check(primary->db().Put(sync, "marker", "v3"));
  timeouts = 2;
  CheckTimeout(db.TryCatchUpWithPrimary());
  CheckTimeout(db.TryCatchUpWithPrimary());
  // Cross a WAL block boundary without rotating the file. The failed reader must keep reporting its error.
  Check(primary->db().Put(sync, "padding", std::string(65536, 'x')));
  CheckTimeout(db.TryCatchUpWithPrimary());
  CheckMarker(db, "v2", 2);
  Check(healthy->db().TryCatchUpWithPrimary());
  CheckMarker(healthy->db(), "v3", 4);

  // Let MANIFEST processing retire the failed reader while preserving the iterator's original view.
  Check(primary->db().Flush(rocksdb::FlushOptions()));
  Check(primary->db().Put(sync, "marker", "v4"));
  Check(db.TryCatchUpWithPrimary());
  CheckMarker(db, "v4", 5);
  held->Seek("marker");
  Check(held->status());
  Require(held->Valid() && held->key() == "marker" && held->value() == "v1", "lost held iterator");
  held.reset();
  Check(healthy->Close());
  Check(secondary->Close());
  Check(primary->Close());
}
}  // namespace kytestore_rocksdb::test

int main(int argc, char** argv) {
  if (argc != 4) return 2;
  kytestore_rocksdb::test::Run({argv[1], argv[2]}, argv[3]);
}
