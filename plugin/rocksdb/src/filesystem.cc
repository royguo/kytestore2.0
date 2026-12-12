#include "filesystem.h"

#include <rocksdb/env.h>

#include <algorithm>
#include <filesystem>
#include <mutex>
#include <set>

#include "files.h"

namespace kytestore_rocksdb {
using kytestore::BlobId;
using rocksdb::FileLock;
using rocksdb::FileOptions;
using rocksdb::FSDirectory;
using rocksdb::FSRandomAccessFile;
using rocksdb::FSSequentialFile;
using rocksdb::FSWritableFile;
using rocksdb::IODebugContext;
using rocksdb::IOOptions;

// The synthetic root is private to one FileSystem instance. Database identities are encoded by Catalog.
static IOStatus Relative(const std::string& path, std::string* result) {
  std::filesystem::path p(path);
  for (const auto& part : p) {
    if (part == "..") return IOStatus::InvalidArgument("parent traversal", path);
  }
  auto normalized = p.lexically_normal().generic_string();
  while (!normalized.empty() && normalized.back() == '/') normalized.pop_back();
  if (normalized == "/db")
    result->clear();
  else if (normalized.starts_with("/db/"))
    *result = normalized.substr(4);
  else
    return IOStatus::InvalidArgument("path outside database", path);
  return IOStatus::OK();
}

static bool Numbered(std::string_view path) {
  const auto slash = path.rfind('/');
  auto name = path.substr(slash == path.npos ? 0 : slash + 1);
  if (name.starts_with("MANIFEST-"))
    name.remove_prefix(9);
  else {
    auto dot = name.rfind('.');
    if (dot == name.npos) return false;
    auto ext = name.substr(dot);
    if (ext != ".sst" && ext != ".ldb" && ext != ".log" && ext != ".blob") return false;
    name = name.substr(0, dot);
  }
  return !name.empty() && name.find_first_not_of("0123456789") == name.npos;
}

class Directory final : public FSDirectory {
 public:
  // Catalog name mutations commit at the MS before returning. Primary admission requires durable data and catalog
  // media.
  IOStatus Fsync(const IOOptions&, IODebugContext*) override { return IOStatus::OK(); }
  IOStatus Close(const IOOptions&, IODebugContext*) override { return IOStatus::OK(); }
};

class FileSystem final : public rocksdb::FileSystem {
 public:
  FileSystem(std::shared_ptr<Catalog> catalog, Mode mode, std::shared_ptr<SecondaryWal> wal)
      : catalog_(std::move(catalog)), mode_(mode), wal_(std::move(wal)) {}
  const char* Name() const override { return "KyteStore"; }

  IOStatus NewSequentialFile(const std::string& path, const FileOptions&, std::unique_ptr<FSSequentialFile>* out,
                             IODebugContext*) override {
    out->reset();
    BlobId id{};
    std::string key;
    auto s = Relative(path, &key);
    if (s.ok()) s = FindFile(key, &id);
    if (!s.ok()) return s;
    const bool replay = wal_ && key.ends_with(".log") && Numbered(key) && wal_->Replaying();
    return OpenSequential(*catalog_, id, out, replay ? wal_ : nullptr);
  }
  IOStatus NewRandomAccessFile(const std::string& path, const FileOptions&, std::unique_ptr<FSRandomAccessFile>* out,
                               IODebugContext*) override {
    out->reset();
    BlobId id{};
    auto s = ReadId(path, &id);
    return s.ok() ? OpenRandom(*catalog_, id, out) : s;
  }
  IOStatus NewWritableFile(const std::string& path, const FileOptions& opts, std::unique_ptr<FSWritableFile>* out,
                           IODebugContext*) override {
    return Writable(path, opts, false, out);
  }
  IOStatus ReopenWritableFile(const std::string& path, const FileOptions& opts, std::unique_ptr<FSWritableFile>* out,
                              IODebugContext*) override {
    return Writable(path, opts, true, out);
  }
  IOStatus ReuseWritableFile(const std::string&, const std::string&, const FileOptions&,
                             std::unique_ptr<FSWritableFile>* out, IODebugContext*) override {
    out->reset();
    return IOStatus::NotSupported("recycling WAL file numbers");
  }

  IOStatus FileExists(const std::string& path, const IOOptions&, IODebugContext*) override {
    std::string key;
    auto s = Relative(path, &key);
    if (!s.ok()) return s;
    BlobId id{};
    s = catalog_->Find("dirs/" + key, &id);
    return s.IsNotFound() ? FindFile(key, &id) : s;
  }
  IOStatus GetChildren(const std::string& path, const IOOptions&, std::vector<std::string>* out,
                       IODebugContext*) override {
    out->clear();
    std::string key;
    auto s = Relative(path, &key);
    if (!s.ok()) return s;
    BlobId marker{};
    s = catalog_->Find("dirs/" + key, &marker);
    if (!s.ok()) return s;
    if (!key.empty()) key.push_back('/');
    std::set<std::string> children;
    for (const char* kind : {"files/", "dirs/"}) {
      const std::string prefix = kind + key;
      std::vector<kytestore::BlobBinding> entries;
      s = catalog_->List(prefix, &entries);
      if (!s.ok()) return s;
      for (const auto& entry : entries) {
        auto suffix = entry.name.substr(prefix.size());
        if (!suffix.empty() && suffix.find('/') == suffix.npos) children.insert(std::move(suffix));
      }
    }
    out->assign(children.begin(), children.end());
    return IOStatus::OK();
  }

  IOStatus GetFileSize(const std::string& path, const IOOptions&, uint64_t* size, IODebugContext*) override {
    *size = 0;
    BlobId id{};
    auto s = ReadId(path, &id);
    if (!s.ok()) return s;
    kytestore::BlobStat st;
    s = ToIO(catalog_->sdk().StatBlob(id, st), path);
    if (s.ok()) *size = st.used_size_bytes;
    return s;
  }
  IOStatus GetFileModificationTime(const std::string&, const IOOptions&, uint64_t* time, IODebugContext*) override {
    *time = 0;
    return IOStatus::NotSupported("the Blob SDK does not expose file modification times");
  }
  IOStatus GetAbsolutePath(const std::string& path, const IOOptions&, std::string* out, IODebugContext*) override {
    std::string key;
    auto s = Relative(path, &key);
    if (s.ok()) *out = key.empty() ? "/db" : "/db/" + key;
    return s;
  }
  IOStatus IsDirectory(const std::string& path, const IOOptions&, bool* result, IODebugContext*) override {
    *result = false;
    std::string key;
    auto s = Relative(path, &key);
    if (!s.ok()) return s;
    BlobId id{};
    s = catalog_->Find("dirs/" + key, &id);
    if (s.ok()) *result = true;
    return s.IsNotFound() ? FindFile(key, &id) : s;
  }
  IOStatus NewDirectory(const std::string& path, const IOOptions& opts, std::unique_ptr<FSDirectory>* out,
                        IODebugContext* dbg) override {
    out->reset();
    bool dir = false;
    auto s = IsDirectory(path, opts, &dir, dbg);
    if (!s.ok()) return s;
    if (!dir) return IOStatus::InvalidArgument("not a directory", path);
    *out = std::make_unique<Directory>();
    return IOStatus::OK();
  }
  IOStatus CreateDir(const std::string& path, const IOOptions&, IODebugContext*) override {
    return MakeDirectory(path, false);
  }
  IOStatus CreateDirIfMissing(const std::string& path, const IOOptions&, IODebugContext*) override {
    return MakeDirectory(path, true);
  }
  IOStatus DeleteDir(const std::string& path, const IOOptions& opts, IODebugContext* dbg) override {
    std::lock_guard lock(mutations_);
    std::string key;
    auto s = WritePath(path, &key);
    if (!s.ok()) return s;
    std::vector<std::string> children;
    s = GetChildren(path, opts, &children, dbg);
    if (!s.ok()) return s;
    if (!children.empty()) return IOStatus::Busy("directory not empty", path);
    BlobId id{};
    s = catalog_->Find("dirs/" + key, &id);
    return s.ok() ? catalog_->Unlink(id, "dirs/" + key) : s;
  }

  IOStatus DeleteFile(const std::string& path, const IOOptions&, IODebugContext*) override {
    std::lock_guard lock(mutations_);
    std::string key;
    auto s = WritePath(path, &key);
    if (!s.ok()) return s;
    BlobId id{};
    s = catalog_->Find("files/" + key, &id);
    if (s.ok()) s = Retain(key, id);
    return s.ok() ? catalog_->Unlink(id, "files/" + key) : s;
  }
  IOStatus RenameFile(const std::string& from, const std::string& to, const IOOptions&, IODebugContext*) override {
    std::lock_guard lock(mutations_);
    std::string src, dst;
    auto s = WritePath(from, &src);
    if (s.ok()) s = WritePath(to, &dst);
    if (!s.ok()) return s;
    BlobId id{};
    s = catalog_->Find("files/" + src, &id);
    if (!s.ok() || src == dst) return s;
    s = CheckDestination(dst);
    if (!s.ok()) return s;
    BlobId old{};
    s = catalog_->Find("files/" + dst, &old);
    if (s.ok() && !SameId(old, id)) {
      if (Numbered(dst)) return IOStatus::Busy("cannot replace immutable file number", dst);
      s = Retain(dst, old);
    }
    if (!s.ok() && !s.IsNotFound()) return s;
    // Numbered inputs may still be resolved by an earlier MANIFEST after a rename.
    if (Numbered(src)) {
      s = Retain(src, id);
      if (!s.ok()) return s;
    }
    return catalog_->Rename(id, "files/" + src, "files/" + dst, true);
  }
  IOStatus LinkFile(const std::string& from, const std::string& to, const IOOptions&, IODebugContext*) override {
    std::lock_guard lock(mutations_);
    std::string dst;
    auto s = WritePath(to, &dst);
    if (s.ok()) s = CheckDestination(dst);
    BlobId id{};
    if (s.ok()) s = ReadId(from, &id);
    return s.ok() ? catalog_->Link(id, "files/" + dst) : s;
  }
  IOStatus LockFile(const std::string& path, const IOOptions&, FileLock** out, IODebugContext*) override {
    *out = nullptr;
    std::lock_guard lock(mutations_);
    std::string key;
    auto s = WritePath(path, &key);
    if (!s.ok()) return s;
    if (key != "LOCK" || db_lock_) return IOStatus::Busy("invalid or already held DB lock", path);
    // Database::Open already acquired the cross-client Primary registration. RocksDB holds this token inside it.
    db_lock_ = std::make_unique<FileLock>();
    *out = db_lock_.get();
    return IOStatus::OK();
  }
  IOStatus UnlockFile(FileLock* token, const IOOptions&, IODebugContext*) override {
    std::lock_guard lock(mutations_);
    if (!token || token != db_lock_.get()) return IOStatus::InvalidArgument("unknown lock");
    db_lock_.reset();
    return IOStatus::OK();
  }
  IOStatus GetTestDirectory(const IOOptions&, std::string*, IODebugContext*) override {
    return IOStatus::NotSupported("test directory");
  }

 private:
  IOStatus WritePath(const std::string& path, std::string* key) const {
    if (mode_ != Mode::Primary) return IOStatus::NotSupported("Secondary has read-only database files");
    return Relative(path, key);
  }
  IOStatus ReadId(const std::string& path, BlobId* id) const {
    std::string key;
    auto s = Relative(path, &key);
    return s.ok() ? FindFile(key, id) : s;
  }
  IOStatus FindFile(const std::string& key, BlobId* id) const {
    auto s = catalog_->Find("files/" + key, id);
    if (s.IsNotFound() && mode_ == Mode::Secondary && Numbered(key)) s = catalog_->Find("retired/names/" + key, id);
    return s;
  }
  IOStatus CheckDestination(const std::string& key) const {
    if (key.empty()) return IOStatus::InvalidArgument("database root is a directory");
    BlobId id{};
    const size_t slash = key.rfind('/');
    auto s = catalog_->Find("dirs/" + (slash == key.npos ? std::string() : key.substr(0, slash)), &id);
    if (!s.ok()) return s;
    s = catalog_->Find("dirs/" + key, &id);
    if (s.ok()) return IOStatus::InvalidArgument("destination is a directory", key);
    if (!s.IsNotFound()) return s;
    if (Numbered(key)) {
      s = catalog_->Find("retired/names/" + key, &id);
      if (s.ok()) {
        // A crash after linking but before unlinking can leave both names on the same live generation.
        BlobId live{};
        auto check = catalog_->Find("files/" + key, &live);
        if (check.ok() && SameId(live, id)) return IOStatus::OK();
        if (!check.ok() && !check.IsNotFound()) return check;
        return IOStatus::Busy("file number is retained; close instances and collect before reuse", key);
      }
      if (!s.IsNotFound()) return s;
    }
    return IOStatus::OK();
  }
  IOStatus MakeDirectory(const std::string& path, bool allow_existing) {
    std::lock_guard lock(mutations_);
    std::string key;
    auto s = Relative(path, &key);
    if (!s.ok()) return s;
    BlobId id{};
    s = catalog_->Find("dirs/" + key, &id);
    if (s.ok()) return allow_existing ? s : IOStatus::Busy("directory exists", path);
    if (!s.IsNotFound()) return s;
    if (mode_ != Mode::Primary) return IOStatus::NotSupported("cannot create a directory on Secondary");
    if (!key.empty()) {
      s = CheckDestination(key);
      if (!s.ok()) return s;
      s = catalog_->Find("files/" + key, &id);
      if (s.ok()) return IOStatus::InvalidArgument("directory collides with file", path);
      if (!s.IsNotFound()) return s;
    }
    return catalog_->Create("dirs/" + key, &id);
  }

  IOStatus Retain(const std::string& key, BlobId id) {
    std::string text;
    auto s = ToIO(kytestore::FormatBlobId(id, text), "format file ID");
    if (!s.ok()) return s;
    auto pin = Numbered(key) ? "retired/names/" + key : "retired/ids/" + text;
    // Install the protective name before removing the live binding. A crash can only leave an extra link.
    s = catalog_->Link(id, pin);
    if (s.IsBusy()) {
      BlobId saved{};
      auto check = catalog_->Find(pin, &saved);
      if (check.ok() && SameId(saved, id)) return IOStatus::OK();
    }
    return s;
  }
  IOStatus Writable(const std::string& path, const FileOptions& opts, bool reopen,
                    std::unique_ptr<FSWritableFile>* out) {
    out->reset();
    std::lock_guard lock(mutations_);
    std::string key;
    auto s = WritePath(path, &key);
    if (s.ok()) s = CheckDestination(key);
    if (!s.ok()) return s;
    const std::string live = "files/" + key;
    BlobId id{};
    s = catalog_->Find(live, &id);
    if (s.ok() && reopen) return OpenWriter(*catalog_, id, opts, out);
    if (s.ok()) {
      if (Numbered(key)) return IOStatus::Busy("cannot replace immutable file number", key);
      s = Retain(key, id);
      if (!s.ok()) return s;
      const auto tmp = catalog_->Temporary();
      s = catalog_->Create(tmp, &id, true);
      if (s.ok()) s = catalog_->Rename(id, tmp, live, true);
    } else if (s.IsNotFound()) {
      s = catalog_->Create(live, &id, true);
    }
    return s.ok() ? OpenWriter(*catalog_, id, opts, out) : s;
  }

  std::shared_ptr<Catalog> catalog_;   // Keeps the installed SDK alive while RocksDB owns file handles.
  Mode mode_;                          // Only Primary may mutate the shared database directory.
  std::shared_ptr<SecondaryWal> wal_;  // Only a database opened as Secondary tracks WAL replay.
  std::mutex mutations_;  // Serializes namespace replacements among Primary foreground and background threads.
  std::unique_ptr<FileLock> db_lock_;  // Inner RocksDB lock under the outer catalog registration.
};

std::shared_ptr<rocksdb::FileSystem> NewFileSystem(std::shared_ptr<Catalog> c, Mode mode,
                                                   std::shared_ptr<SecondaryWal> wal) {
  return std::make_shared<FileSystem>(std::move(c), mode, std::move(wal));
}
}  // namespace kytestore_rocksdb
