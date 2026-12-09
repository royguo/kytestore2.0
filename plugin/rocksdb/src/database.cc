#include "kytestore_rocksdb/database.h"

#include <rocksdb/env.h>

#include <filesystem>

#include "filesystem.h"

namespace kytestore_rocksdb {
struct Database::State {
  std::shared_ptr<Catalog> catalog;   // Outlives the Env and every file handle.
  std::unique_ptr<rocksdb::Env> env;  // Composite Env retains the remote FileSystem.
  std::unique_ptr<rocksdb::DB> db;    // Destroy before releasing the directory registration.
};

Database::Database(std::unique_ptr<State> state) : state_(std::move(state)) {}
Database::~Database() { Close().PermitUncheckedError(); }
rocksdb::DB& Database::db() const { return *state_->db; }

rocksdb::Status Database::Open(const OpenOptions& opts, std::unique_ptr<Database>* out) {
  if (!out || *out || opts.log_directory.empty())
    return rocksdb::Status::InvalidArgument("empty result and private log directory required");
  if (opts.mode != Mode::Primary && opts.mode != Mode::Secondary) return rocksdb::Status::InvalidArgument("DB mode");
  if (opts.mode == Mode::Primary && !opts.stable_writes)
    return rocksdb::Status::NotSupported("KyteStore 2.1 Primary requires power-loss-safe acknowledged writes");
  if (opts.mode == Mode::Secondary && opts.create_if_missing)
    return rocksdb::Status::InvalidArgument("a Secondary cannot create a database");
  auto state = std::make_unique<State>();
  state->catalog = std::make_shared<Catalog>();
  auto s = state->catalog->Connect(opts.connection, /*create_missing_namespace=*/true);
  if (!s.ok()) return s;
  std::error_code ec;
  const auto local = std::filesystem::absolute(opts.log_directory, ec);
  if (ec) return rocksdb::Status::IOError("resolve log directory", ec.message());
  std::filesystem::create_directories(local, ec);
  if (ec) return rocksdb::Status::IOError("create log directory", ec.message());

  rocksdb::Options options;
  options.create_if_missing = opts.create_if_missing;
  options.compression = rocksdb::kNoCompression;
  options.max_open_files = -1;
  if (opts.manifest_roll_bytes) options.max_manifest_file_size = opts.manifest_roll_bytes;
  auto status = rocksdb::Env::Default()->NewLogger((local / "LOG").string(), &options.info_log);
  if (!status.ok()) return status;

  // Register before upstream reads CURRENT. Hold the registration until background I/O and all handles have closed.
  s = state->catalog->Enter(opts.mode);
  if (!s.ok()) return s;
  state->env = rocksdb::NewCompositeEnv(NewFileSystem(state->catalog, opts.mode));
  options.env = state->env.get();
  if (opts.mode == Mode::Primary)
    status = rocksdb::DB::Open(options, "/db", &state->db);
  else
    status = rocksdb::DB::OpenAsSecondary(options, "/db", local.string(), &state->db);
  if (!status.ok()) {
    state->db.reset();
    state->env.reset();
    auto released = state->catalog->Leave();
    return released.ok() ? status : released;
  }
  out->reset(new Database(std::move(state)));
  return rocksdb::Status::OK();
}

rocksdb::Status Database::Close() {
  if (!state_) return rocksdb::Status::OK();
  rocksdb::Status s;
  if (state_->db) {
    s = state_->db->Close();
    if (s.IsAborted()) return s;
    state_->db.reset();
    state_->env.reset();
  }
  auto released = state_->catalog->Leave();
  if (released.ok()) state_.reset();
  return s.ok() ? released : s;
}

rocksdb::Status CollectRetired(const Connection& conn) {
  Catalog catalog;
  auto s = catalog.Connect(conn);
  return s.ok() ? catalog.Collect() : s;
}
rocksdb::Status ListOwners(const Connection& conn, std::vector<Owner>* owners) {
  if (!owners) return rocksdb::Status::InvalidArgument("missing owner list");
  Catalog catalog;
  auto s = catalog.Connect(conn);
  return s.ok() ? catalog.Owners(owners) : s;
}
rocksdb::Status ReleaseFencedOwner(const Connection& conn, const Owner& owner) {
  Catalog catalog;
  auto s = catalog.Connect(conn);
  return s.ok() ? catalog.Release(owner) : s;
}
}  // namespace kytestore_rocksdb
