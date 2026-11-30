#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <filesystem>

#include "kyte/meta/metadata_gc.h"
#include "kytestore/system_util.h"

namespace kyte::meta {
std::vector<StoreKey> Transaction::Keys(const StoreKey& first, const StoreKey& last, size_t limit, bool reverse) const {
  std::vector<StoreKey> keys;
  for (auto& [key, value] : Range(first, last, limit, reverse)) keys.push_back(std::move(key));
  return keys;
}
void Transaction::Erase(const StoreKey& key, AuditIdentity subject) {
  if (RemoveRow(key)) RecordErase(key, std::move(subject));
}
void Transaction::RecordErase(const StoreKey& key, AuditIdentity subject) {
  if (key.table == Table::GcAuditBatch) return;
  switch (key.table) {
    case Table::Blob:
    case Table::Alias:
    case Table::Mapping:
    case Table::Reclaim:
    case Table::RemovalLease:
    case Table::GcMember:
      subject.blob = key.owner;
      break;
    case Table::OwnerBlob:
      subject.blob = key.index;
      break;
    case Table::Group:
      subject.group = key.owner;
      break;
    case Table::Work:
      subject.task = key.owner;
      break;
    case Table::Ready:
      subject.task = key.index;
      break;
    default:
      break;
  }
  audit_.push_back({key, std::move(subject)});
}
void Transaction::LogicalRemoval(uint64_t blob) { audit_.push_back({{Table::Blob, blob}, {blob}, true}); }
void Transaction::DiscardWrites() {
  RollbackWrites();
  audit_.clear();
}
void Transaction::PersistAudit(const Call& call, bool collection) {
  if (audit_.empty()) return;
  static const std::string origin = [] {
    std::string id;
    if (!kytestore::SystemUtil::RandomStorageId(id)) throw StoreFailure{{KYTESTORE_IO_ERROR, "audit process identity"}};
    return id;
  }();
  std::string id;
  if (!kytestore::SystemUtil::RandomStorageId(id)) throw StoreFailure{{KYTESTORE_IO_ERROR, "audit event identity"}};
  // The same immutable key and event ordinal survive a crash between file sync and SQL acknowledgement.
  const auto now = NowMicros();
  constexpr size_t entries = 32;
  for (size_t offset = 0; offset < audit_.size(); offset += entries) {
    AuditBatch batch{origin, call.trace_id, collection};
    const auto count = std::min(entries, audit_.size() - offset);
    batch.events.assign(std::make_move_iterator(audit_.begin() + offset),
                        std::make_move_iterator(audit_.begin() + offset + count));
    Put({Table::GcAuditBatch, now, offset / entries, id}, std::move(batch));
  }
  audit_.clear();
}

static std::string AuditHex(std::string_view bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string hex;
  hex.reserve(2 * bytes.size());
  for (unsigned char c : bytes) {
    hex.push_back(digits[c >> 4]);
    hex.push_back(digits[c & 15]);
  }
  return hex;
}
Status MetadataGc::AppendAuditFile(std::string_view path, uint64_t ns, const StoreKey& key, const AuditBatch& batch) {
  static constexpr std::array names{"sequence",      "session", "blob",      "name",     "alias",
                                    "owner_blob",    "group",   "mapping",   "physical", "operation",
                                    "work",          "ready",   "disk",      "reclaim",  "session_expiry",
                                    "removal_lease", "gc_due",  "gc_member", "gc_state", "gc_audit_batch"};
  std::string lines;
  for (size_t i = 0; i < batch.events.size(); ++i) {
    const auto& [k, s, tombstone] = batch.events[i];
    if (size_t(k.table) >= names.size()) return {KYTESTORE_CORRUPTION, "invalid MS audit family"};
    const bool index = k.table == Table::Ready || k.table == Table::SessionExpiry || k.table == Table::GcDue;
    lines += "event=" + std::string(tombstone ? "blob_logically_deleted" : "metadata_removed") +
             " namespace_id=" + std::to_string(ns) + " time_us=" + std::to_string(key.owner) + " batch=" + key.name +
             " part=" + std::to_string(key.index) + " entry=" + std::to_string(i) + " origin=" + batch.origin +
             " trace_id=" + std::to_string(batch.trace_id) + " family=" + names[size_t(k.table)] +
             " owner=" + std::to_string(k.owner) + " index=" + std::to_string(k.index) +
             " suffix_hex=" + AuditHex(k.name) + " reason=" +
             (batch.collection ? "collection"
              : index          ? "index_update"
                               : "lifecycle") +
             " blob_id=" + std::to_string(s.blob) + " group_id=" + std::to_string(s.group) +
             " task_id=" + std::to_string(s.task) + " unique_id=" + std::to_string(s.uid) +
             " revision=" + std::to_string(s.revision) + " node_id_hex=" + AuditHex(s.target.node_id) +
             " disk_id_hex=" + AuditHex(s.target.disk_id) + "\n";
  }
  const std::filesystem::path file(path);
  const auto parent = file.has_parent_path() ? file.parent_path() : std::filesystem::path(".");
  const auto name = file.filename();
  const int dir = ::open(parent.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC);
  if (dir < 0) return {KYTESTORE_IO_ERROR, "cannot open MS audit directory errno=" + std::to_string(errno)};
  const int fd = ::openat(dir, name.c_str(), O_RDWR | O_APPEND | O_CREAT | O_CLOEXEC, 0640);
  // Multiple processes may use the same configured file. A failed/partial last line stays distinguishable on retry.
  bool ok = fd >= 0 && ::flock(fd, LOCK_EX | LOCK_NB) == 0;
  struct stat statbuf {};
  ok = ok && ::fstat(fd, &statbuf) == 0 && S_ISREG(statbuf.st_mode);
  if (ok && statbuf.st_size) {
    char last;
    ok = ::pread(fd, &last, 1, statbuf.st_size - 1) == 1;
    if (ok && last != '\n') ok = ::write(fd, "\n", 1) == 1;
  }
  for (std::string_view remaining(lines); ok && !remaining.empty();) {
    auto n = ::write(fd, remaining.data(), remaining.size());
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0)
      ok = false;
    else
      remaining.remove_prefix(static_cast<size_t>(n));
  }
  ok = ok && ::fdatasync(fd) == 0 && ::fsync(dir) == 0;
  const int error = errno;
  if (fd >= 0) ::close(fd);
  ::close(dir);
  return ok ? Status{}
            : Status{KYTESTORE_IO_ERROR, "MS deletion audit append or sync failed errno=" + std::to_string(error)};
}
}  // namespace kyte::meta
