#include "bucket/files.h"

#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <fstream>
#include <sstream>
#include <thread>
#include <unordered_set>

namespace kytestore::cache {
static constexpr size_t kTransferBytes = 1U << 20;

// Aligned EC requires full stripes. Only the final transfer carries padding, never the native file or its directory.
static uint64_t StoredLength(uint64_t bytes, const BlobCreateOptions& options) {
  if (options.replica_type != ReplicaType::EcAw) return bytes;
  const auto stripe = options.ec.stripe_size_bytes;
  return ((bytes + stripe - 1) / stripe) * stripe;
}

// A lost reply for an unreferenced object cannot have changed the lease head. Only a lost PublishLeaseHead
// reply makes the publication itself ambiguous. Let a validated owner keep its local data for another Flush.
static Status Unpublished(Status s) {
  if (s.code != KYTESTORE_OUTCOME_UNKNOWN) return s;
  const auto code =
      s.cause_code == KYTESTORE_BUSY || s.cause_code == KYTESTORE_NO_SPACE ? s.cause_code : KYTESTORE_UNAVAILABLE;
  return {code, "cache file upload incomplete before publication", s.cause_code};
}

static Status ObjectName(uint64_t& token) {
  if (getentropy(&token, sizeof(token)) || !token) return {KYTESTORE_IO_ERROR, "cannot allocate cache file name"};
  return {};
}

RemoteFiles::RemoteFiles(const Sdk& sdk, const Options& options, std::string identity)
    : sdk_(sdk),
      native_{.replica_type = options.replica_type,
              .ec = options.ec,
              .replica_count = options.replica_count,
              .namespace_id = ResolveNamespaceId(options.namespace_id)},
      upload_mib_per_second_(options.upload_mib_per_second),
      identity_(std::move(identity)),
      prefix_("__kytestore_cache/bucket/" + identity_ + "/") {}

std::string RemoteFiles::ObjectPath(std::string_view file, uint64_t token) const {
  return prefix_ + (file.ends_with(".blob") ? "blob/" : "sst/") + std::to_string(token);
}

Status RemoteFiles::Upload(const std::string& name, uint64_t bytes, std::istream& source, BlobCreateOptions options,
                           BlobId& id, bool retry) const {
  if (!bytes || bytes > BlobCreateOptions::kMaxCapacityBytes) return {KYTESTORE_REQUEST_TOO_LARGE};
  options.blob_name = name;
  options.capacity_bytes = options.expected_blob_size_bytes = StoredLength(bytes, options);
  if (options.capacity_bytes > BlobCreateOptions::kMaxCapacityBytes) return {KYTESTORE_REQUEST_TOO_LARGE};
  const size_t stripe = options.replica_type == ReplicaType::EcAw ? options.ec.stripe_size_bytes : 1;
  const size_t batch = std::max(stripe, kTransferBytes / stripe * stripe);
  std::vector<char> buffer(std::min<uint64_t>(batch, options.capacity_bytes));
  auto s = sdk_.CreateBlob(options, id);
  if (!s.ok()) return s;
  BlobHandle writer;
  s = sdk_.OpenBlob(id, BlobOpenMode::Append, writer);
  // Refill starts when the CS admits the request. Its arrival may lag our send by more than the
  // refill interval, so pace from the last acknowledgement and overlap with the next local read.
  // A single-fragment file never waits for pacing. A busy retry uses a new Blob and a lower rate.
  uint32_t rate = upload_mib_per_second_;
  if (retry) rate = rate ? std::max(1u, rate / 2) : 250u;
  std::chrono::steady_clock::time_point next;
  for (uint64_t offset = 0; s.ok() && offset < bytes;) {
    const size_t n = std::min<uint64_t>(buffer.size(), bytes - offset);
    if (!source.read(buffer.data(), n)) {
      s = {KYTESTORE_IO_ERROR, "short read of local RocksDB file"};
      break;
    }
    const auto write = StoredLength(n, options);
    std::fill(buffer.begin() + n, buffer.begin() + write, 0);
    if (rate && offset) std::this_thread::sleep_until(next);
    BlobAppendResult result{};
    s = writer.Append({buffer.data(), write}, result);
    if (s.ok() && (result.offset != offset || result.length != write)) s = {KYTESTORE_CORRUPTION, "short cache append"};
    offset += n;
    if (rate && offset < bytes) {
      const auto interval = std::chrono::nanoseconds((write * 1'000'000'000ULL) / (uint64_t{rate} << 20));
      next = std::chrono::steady_clock::now() + interval;
    }
  }
  uint64_t end = 0;
  if (s.ok()) s = writer.Sync(end);
  if (s.ok() && end != options.capacity_bytes) s = {KYTESTORE_CORRUPTION, "cache file size differs after Sync"};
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
      (expected ? stat.used_size_bytes != StoredLength(expected, native_)
                : stat.used_size_bytes > FileDirectory::kMaxBytes))
    return {KYTESTORE_CORRUPTION, "incomplete or invalid cache file"};
  const auto length = expected ? expected : stat.used_size_bytes;
  std::vector<char> buffer(std::min<uint64_t>(kTransferBytes, length));
  BlobHandle reader;
  s = sdk_.OpenBlob(id, BlobOpenMode::ReadOnly, reader);
  if (!s.ok()) return s;
  for (uint64_t offset = 0; s.ok() && offset < length;) {
    size_t n = std::min<uint64_t>(buffer.size(), length - offset), read = 0;
    s = reader.PRead(offset, buffer.data(), n, read);
    if (s.ok() && read != n) s = {KYTESTORE_CORRUPTION, "short remote cache read"};
    if (s.ok() && !dest.write(buffer.data(), n)) s = {KYTESTORE_IO_ERROR, "cannot stage local RocksDB file"};
    offset += n;
  }
  auto closed = reader.Close();
  return s.ok() ? closed : s;
}

Status RemoteFiles::Restore(BucketStore& store, BlobId head) {
  entries_.clear();
  std::ostringstream bytes;
  auto s = Download(head, 0, bytes);
  if (!s.ok()) return s;
  FileDirectory files;
  s = files.Decode(identity_, bytes.str());
  if (!s.ok()) return s;
  s = store.Prepare();
  if (!s.ok()) return s;
  const auto base = store.Path() + "/";
  for (const auto& [name, table] : files.entries) {
    BlobId id{};
    s = sdk_.LookupBlobId(ObjectPath(name, table.token), id, native_.namespace_id);
    if (!s.ok()) return s;
    std::ofstream dest(base + name, std::ios::binary);
    s = Download(id, table.bytes, dest);
    if (!s.ok()) return s;
    dest.close();
    if (!dest) return {KYTESTORE_IO_ERROR, "cannot close local RocksDB file"};
  }
  // Only a complete local set is opened. RocksDB recreates transient logs and OPTIONS from our fixed CF options.
  auto* env = engine::Env::Default();
  auto status = engine::WriteStringToFile(env, files.manifest, base + files.current);
  if (status.ok()) status = engine::WriteStringToFile(env, files.current + "\n", base + "CURRENT");
  if (!status.ok()) return EngineStatus(status);
  entries_ = std::move(files.entries);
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
    } else if (file.file_type == engine::kTableFile || file.file_type == engine::kBlobFile) {
      auto old = entries_.find(name);
      if (old != entries_.end() && old->second.bytes == file.size) {
        files.entries.emplace(name, old->second);
        continue;
      }
      FileDirectory::Entry entry{0, file.size};
      // A partial Append cannot be replayed on the same Blob. Reopen the pinned source and use a fresh
      // object for at most one retry after CS backpressure. Leave other failures to the caller.
      for (unsigned attempt = 0; attempt < 2; ++attempt) {
        auto status = ObjectName(entry.token);
        if (!status.ok()) return status;
        std::ifstream src(file.directory + "/" + name, std::ios::binary);
        if (!src) return {KYTESTORE_IO_ERROR, "cannot open local RocksDB file"};
        BlobId id{};
        status = Unpublished(Upload(ObjectPath(name, entry.token), entry.bytes, src, native_, id, attempt != 0));
        if (status.ok()) break;
        if (attempt != 0 || status.code != KYTESTORE_BUSY) return status;
        std::this_thread::sleep_for(std::chrono::milliseconds(4));
      }
      files.entries.emplace(name, entry);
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
  if (!files.entries.empty() && files.entries == entries_) return {};
  std::string bytes;
  auto s = files.Encode(identity_, bytes);
  if (!s.ok()) return s;
  uint64_t token;
  s = ObjectName(token);
  if (!s.ok()) return s;
  BlobId next{};
  const uint64_t length = bytes.size();
  std::istringstream source(std::move(bytes));
  // Keep the small changing control files replicated even when native files use EC.
  BlobCreateOptions control{};
  control.namespace_id = native_.namespace_id;
  control.replica_count = native_.replica_count;
  s = Unpublished(Upload(prefix_ + "directory/" + std::to_string(token), length, source, control, next));
  if (!s.ok()) return s;
  // An owner that lost its lease cannot replace the directory. An uncertain reply must leave the files alone.
  s = sdk_.PublishLeaseHead(native_.namespace_id, resource, grant, next);
  if (!s.ok()) return s;
  grant.head = next;
  entries_ = std::move(files.entries);
  return {};
}

void RemoteFiles::Collect(std::string_view resource, const kytestore_lease_state_t& grant) const {
  std::unordered_set<std::string> keep;
  for (const auto& [name, table] : entries_) keep.insert(ObjectPath(name, table.token));
  std::string after;
  for (;;) {
    BlobListPage page;
    if (!sdk_.ListBlobs(prefix_, after, 64, page, native_.namespace_id).ok()) return;
    // Validate after listing. A paused owner may unlink only these exact old IDs. Future owners reuse only
    // referenced immutable files and always allocate new names for new files.
    kytestore_lease_state_t state{};
    if (!sdk_.InspectLease(native_.namespace_id, resource, state).ok() || state.owner != grant.owner ||
        state.fence != grant.fence || state.head.low != grant.head.low || state.head.high != grant.head.high)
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
