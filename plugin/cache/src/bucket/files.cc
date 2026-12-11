#include "bucket/files.h"

#include <unistd.h>

#include <algorithm>
#include <fstream>
#include <sstream>
#include <unordered_set>

namespace kytestore::cache {
static constexpr size_t kTransferBytes = 256 * 1024;
static Status ObjectName(uint64_t& token) {
  if (getentropy(&token, sizeof(token)) || !token) return {KYTESTORE_IO_ERROR, "cannot allocate cache file name"};
  return {};
}

RemoteFiles::RemoteFiles(const Sdk& sdk, uint16_t ns, std::string identity)
    : sdk_(sdk), ns_(ns), identity_(std::move(identity)), prefix_("__kytestore_cache/bucket/" + identity_ + "/") {}

std::string RemoteFiles::TableName(uint64_t token) const { return prefix_ + "sst/" + std::to_string(token); }

Status RemoteFiles::Upload(const std::string& name, uint64_t bytes, std::istream& source, BlobId& id) const {
  BlobCreateOptions options{};
  options.blob_name = name;
  options.namespace_id = ns_;
  options.capacity_bytes = options.expected_blob_size_bytes = bytes;
  std::vector<char> buffer(std::min<uint64_t>(kTransferBytes, bytes));
  auto s = sdk_.CreateBlob(options, id);
  if (!s.ok()) return s;
  BlobHandle writer;
  s = sdk_.OpenBlob(id, BlobOpenMode::Append, writer);
  for (uint64_t offset = 0; s.ok() && offset < bytes;) {
    const size_t n = std::min<uint64_t>(buffer.size(), bytes - offset);
    if (!source.read(buffer.data(), n)) {
      s = {KYTESTORE_IO_ERROR, "short read of local RocksDB file"};
      break;
    }
    BlobAppendResult result{};
    s = writer.Append({buffer.data(), n}, result);
    if (s.ok() && (result.offset != offset || result.length != n)) s = {KYTESTORE_CORRUPTION, "short cache append"};
    offset += n;
  }
  uint64_t end = 0;
  if (s.ok()) s = writer.Sync(end);
  if (s.ok() && end != bytes) s = {KYTESTORE_CORRUPTION, "cache file size differs after Sync"};
  auto closed = writer.Close();
  if (s.ok()) s = closed;
  if (!s.ok()) sdk_.UnlinkBlob(id, name);
  return s;
}

Status RemoteFiles::Download(BlobId id, uint64_t expected, std::ostream& dest) const {
  BlobStat stat;
  auto s = sdk_.StatBlob(id, stat);
  if (!s.ok()) return s;
  if (!stat.used_size_bytes || stat.first_valid_offset || stat.used_size_bytes != stat.capacity_bytes ||
      (expected ? stat.used_size_bytes != expected : stat.used_size_bytes > FileDirectory::kMaxBytes))
    return {KYTESTORE_CORRUPTION, "incomplete or invalid cache file"};
  std::vector<char> buffer(std::min<uint64_t>(kTransferBytes, stat.used_size_bytes));
  BlobHandle reader;
  s = sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, reader);
  if (!s.ok()) return s;
  for (uint64_t offset = 0; s.ok() && offset < stat.used_size_bytes;) {
    size_t n = std::min<uint64_t>(buffer.size(), stat.used_size_bytes - offset), read = 0;
    s = reader.PRead(offset, buffer.data(), n, read);
    if (s.ok() && read != n) s = {KYTESTORE_CORRUPTION, "short remote cache read"};
    if (s.ok() && !dest.write(buffer.data(), n)) s = {KYTESTORE_IO_ERROR, "cannot stage local RocksDB file"};
    offset += n;
  }
  auto closed = reader.Close();
  return s.ok() ? closed : s;
}

Status RemoteFiles::Restore(BucketStore& store, BlobId head) {
  tables_.clear();
  std::ostringstream bytes;
  auto s = Download(head, 0, bytes);
  if (!s.ok()) return s;
  FileDirectory files;
  s = files.Decode(identity_, bytes.str());
  if (!s.ok()) return s;
  s = store.Prepare();
  if (!s.ok()) return s;
  const auto base = store.Path() + "/";
  for (const auto& [name, table] : files.tables) {
    BlobId id{};
    s = sdk_.LookupBlobId(TableName(table.token), id, ns_);
    if (!s.ok()) return s;
    std::ofstream dest(base + name, std::ios::binary);
    s = Download(id, table.bytes, dest);
    if (!s.ok()) return s;
    dest.close();
    if (!dest) return {KYTESTORE_IO_ERROR, "cannot close local SST"};
  }
  // Only a complete local set is opened. RocksDB recreates transient logs and OPTIONS from our fixed CF options.
  auto* env = engine::Env::Default();
  auto status = engine::WriteStringToFile(env, files.manifest, base + files.current);
  if (status.ok()) status = engine::WriteStringToFile(env, files.current + "\n", base + "CURRENT");
  if (!status.ok()) return EngineStatus(status);
  tables_ = std::move(files.tables);
  return {};
}

Status RemoteFiles::Capture(BucketStore& store, FileDirectory& files) const {
  // Automatic flush notifications describe sealed files. Never force another MemTable flush from that notification.
  engine::LiveFilesStorageInfoOptions options;
  options.wal_size_for_flush = UINT64_MAX;
  std::vector<engine::LiveFileStorageInfo> live;
  auto s = store.db_->GetLiveFilesStorageInfo(options, &live);
  if (!s.ok()) return EngineStatus(s);
  for (const auto& file : live) {
    const auto& name = file.relative_filename;
    if (file.file_type == engine::kDescriptorFile) {
      if (!file.size || file.size > FileDirectory::kMaxBytes)
        return {KYTESTORE_REQUEST_TOO_LARGE, "invalid MANIFEST size"};
      files.current = name;
      files.manifest.resize(file.size);
      // The current manifest may grow while copying. Use only the committed prefix returned by RocksDB.
      std::ifstream src(file.directory + "/" + name, std::ios::binary);
      if (!src.read(files.manifest.data(), file.size)) return {KYTESTORE_IO_ERROR, "cannot read MANIFEST"};
    } else if (file.file_type == engine::kTableFile) {
      auto old = tables_.find(name);
      if (old != tables_.end() && old->second.bytes == file.size) {
        files.tables.emplace(name, old->second);
        continue;
      }
      FileDirectory::Table table{0, file.size};
      auto status = ObjectName(table.token);
      if (!status.ok()) return status;
      std::ifstream src(file.directory + "/" + name, std::ios::binary);
      if (!src) return {KYTESTORE_IO_ERROR, "cannot open local SST"};
      BlobId id{};
      status = Upload(TableName(table.token), table.bytes, src, id);
      if (!status.ok()) return status;
      files.tables.emplace(name, table);
    } else if (file.file_type != engine::kCurrentFile && file.file_type != engine::kOptionsFile &&
               file.file_type != engine::kWalFile) {
      return {KYTESTORE_UNSUPPORTED, "unexpected RocksDB file type"};
    }
  }
  return {};
}

Status RemoteFiles::Publish(BucketStore& store, std::string_view resource, kytestore_lease_state_t& grant) {
  // Compaction may retire an input file while we stream it. Hold RocksDB's deletion guard through the last copy.
  FileDirectory files;
  {
    auto pin = store.db_->DisableFileDeletions();
    if (!pin.ok()) return EngineStatus(pin);
    struct Guard {
      engine::DB& db;  // The calling bucket keeps this DB alive for the entire capture.
      ~Guard() { db.EnableFileDeletions().PermitUncheckedError(); }
    } guard{*store.db_};
    auto s = Capture(store, files);
    if (!s.ok()) return s;
  }
  // One atomic flush can notify us once per CF. Identical live files already have a usable directory.
  // An explicit empty start always publishes, even if a previous owner had an empty table list.
  if (!files.tables.empty() && files.tables == tables_) return {};
  std::string bytes;
  auto s = files.Encode(identity_, bytes);
  if (!s.ok()) return s;
  uint64_t token;
  s = ObjectName(token);
  if (!s.ok()) return s;
  BlobId next{};
  const uint64_t length = bytes.size();
  std::istringstream source(std::move(bytes));
  s = Upload(prefix_ + "directory/" + std::to_string(token), length, source, next);
  if (!s.ok()) return s;
  // An owner that lost its lease cannot replace the directory. An uncertain reply must leave the files alone.
  s = sdk_.PublishLeaseHead(ns_, resource, grant, next);
  if (!s.ok()) return s;
  grant.head = next;
  tables_ = std::move(files.tables);
  return {};
}

void RemoteFiles::Collect(std::string_view resource, const kytestore_lease_state_t& grant) const {
  std::unordered_set<std::string> keep;
  for (const auto& [name, table] : tables_) keep.insert(TableName(table.token));
  std::string after;
  for (;;) {
    BlobListPage page;
    if (!sdk_.ListBlobs(prefix_, after, 64, page, ns_).ok()) return;
    // Validate after listing. A paused owner may unlink only these exact old IDs. Future owners reuse only
    // referenced immutable files and always allocate new names for new files.
    kytestore_lease_state_t state{};
    if (!sdk_.InspectLease(ns_, resource, state).ok() || state.owner != grant.owner || state.fence != grant.fence ||
        state.head.low != grant.head.low || state.head.high != grant.head.high)
      return;
    for (const auto& entry : page.entries) {
      if (entry.id.low == grant.head.low && entry.id.high == grant.head.high) continue;
      if (entry.name.starts_with(prefix_) && !keep.contains(entry.name)) sdk_.UnlinkBlob(entry.id, entry.name);
    }
    if (!page.has_more || page.entries.empty()) return;
    after = page.entries.back().name;
  }
}
}  // namespace kytestore::cache
