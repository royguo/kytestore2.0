#include "service/store_identity.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>

#include <algorithm>
#include <filesystem>

#include "chunkserver/io_util.h"
#include "common/system_util.h"
#include "protocol/metadata_format.h"

namespace kyte::v2::local {
Result StoreIdentity::RandomId(std::string& out) {
  return kytestore::SystemUtil::RandomStorageId(out) ? Result{} : IoUtil::Error("generate storage identity");
}

Result StoreIdentity::LoadNode(const std::string& path, bool allow_create, std::string& id) {
  if (allow_create) {
    std::error_code ec;
    std::filesystem::create_directories(path, ec);
    if (ec) return {Code::kIoError, "create node-config-dir " + path + ": " + ec.message()};
  }
  IoUtil::Fd dir(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
  if (dir.value < 0) {
    if (!allow_create && errno == ENOENT)
      return IoUtil::Corrupt("missing node-config-dir for an initialized disk; restore node identity");
    return IoUtil::Error("open node-config-dir");
  }
  IoUtil::Fd lock(::openat(dir.value, "chunkserver.lock", O_CREAT | O_RDWR | O_CLOEXEC | O_NOFOLLOW, 0600));
  if (lock.value < 0) return IoUtil::Error("open chunkserver.lock");
  while (::flock(lock.value, LOCK_EX) < 0)
    if (errno != EINTR) return IoUtil::Error("lock chunkserver.conf");
  constexpr char name[] = "chunkserver.conf", temp[] = "chunkserver.conf.tmp";
  constexpr std::string_view prefix = "node_id=";
  constexpr size_t size = prefix.size() + 32 + 1;
  IoUtil::Fd existing(::openat(dir.value, name, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK));
  if (existing.value >= 0) {
    struct stat st {};
    if (::fstat(existing.value, &st) < 0) return IoUtil::Error("stat chunkserver.conf");
    if (!S_ISREG(st.st_mode) || st.st_size != size) return IoUtil::Corrupt("invalid chunkserver.conf size");
    std::array<char, size> bytes{};
    auto r = IoUtil::ReadAll(existing.value, bytes.data(), bytes.size());
    if (!r.ok()) return r;
    std::string_view record(bytes.data(), bytes.size()), value = record.substr(prefix.size(), 32);
    if (!record.starts_with(prefix) || record.back() != '\n' || !MetadataEncoding::ValidStorageId(value))
      return IoUtil::Corrupt("invalid node_id in chunkserver.conf");
    id = value;
    return {};
  }
  if (errno != ENOENT) return IoUtil::Error("open chunkserver.conf");
  if (!allow_create) return IoUtil::Corrupt("missing chunkserver.conf for an initialized disk; restore node identity");
  if (::unlinkat(dir.value, temp, 0) < 0 && errno != ENOENT) return IoUtil::Error("unlink unpublished node identity");
  IoUtil::Fd output(::openat(dir.value, temp, O_CREAT | O_EXCL | O_WRONLY | O_DIRECT | O_CLOEXEC | O_NOFOLLOW, 0600));
  if (output.value < 0) return IoUtil::Error("create temporary node identity");
  std::string generated;
  auto r = RandomId(generated);
  if (!r.ok()) return r;
  alignas(kPageBytes) std::array<char, kPageBytes> bytes{};
  std::copy(prefix.begin(), prefix.end(), bytes.begin());
  std::copy(generated.begin(), generated.end(), bytes.begin() + prefix.size());
  bytes[size - 1] = '\n';
  r = IoUtil::WriteDirectTail(output.value, bytes, size, 0, "write node identity");
  if (r.ok()) r = IoUtil::Sync(output.value);
  if (!r.ok()) return r;
  if (::renameat(dir.value, temp, dir.value, name) < 0) return IoUtil::Error("publish node identity");
  r = IoUtil::Sync(dir.value, true);
  if (r.ok()) {
    const auto parent = std::filesystem::absolute(path).parent_path();
    IoUtil::Fd parent_dir(::open(parent.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC));
    if (parent_dir.value < 0) return IoUtil::Error("open node-config-dir parent");
    r = IoUtil::Sync(parent_dir.value, true);
  }
  if (r.ok()) id = std::move(generated);
  return r;
}

Result DiskMetadataDirectory::Publish(int directory_fd, std::string_view disk_id, std::string_view node_id,
                                      uint64_t upper) {
  // The directory is exclusively owned. A crash may leave either identity
  // generation and an unpublished temporary; no SN was issued from the latter.
  if (::unlinkat(directory_fd, DiskIdentityFormat::kTemporary, 0) != 0 && errno != ENOENT)
    return IoUtil::Error("remove unpublished disk identity");
  alignas(kPageBytes) std::array<char, kPageBytes> block;
  DiskIdentityFormat::Encode(block.data(), disk_id, node_id, upper);
  const int fd = ::openat(directory_fd, DiskIdentityFormat::kTemporary,
                          O_CREAT | O_EXCL | O_WRONLY | O_DIRECT | O_CLOEXEC | O_NOFOLLOW, 0600);
  IoUtil::Fd opened{fd};
  if (fd < 0) return IoUtil::Error("create direct disk identity");
  auto result = IoUtil::WriteDirectTail(fd, block, DiskIdentityFormat::kRecordBytes, 0, "write disk identity");
  if (!result.ok()) return result;
  result = IoUtil::Sync(fd);
  if (!result.ok()) return result;
  if (::close(std::exchange(opened.value, -1)) != 0) return IoUtil::Error("close disk identity");
  if (::renameat(directory_fd, DiskIdentityFormat::kTemporary, directory_fd, DiskIdentityFormat::kName) != 0)
    return IoUtil::Error("publish disk identity");
  if (::fsync(directory_fd) != 0) return IoUtil::Error("sync disk identity directory");
  return {};
}

Result DiskMetadataDirectory::Open(const std::string& directory, std::string_view expected_node, bool allow_create,
                                   std::string_view expected_disk) {
  return OpenImpl(directory, expected_node, allow_create, expected_disk, false);
}
Result DiskMetadataDirectory::OpenForInspection(const std::string& directory) {
  return OpenImpl(directory, {}, false, {}, true);
}
Result DiskMetadataDirectory::OpenImpl(const std::string& directory, std::string_view expected_node, bool allow_create,
                                       std::string_view expected_disk, bool inspecting) {
  if (fd() >= 0) return {Code::kConflict, "metadata directory already opened"};
  directory_fd_.value = ::open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd() < 0) return IoUtil::Error("open disk directory");
  const int lock_flags = inspecting ? O_RDONLY : (O_CREAT | O_RDWR);
  lock_fd_.value = ::openat(fd(), ".kyte.lock", lock_flags | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600);
  if (lock_fd_.value < 0) return IoUtil::Error("open disk lock");
  if (::flock(lock_fd_.value, (inspecting ? LOCK_SH : LOCK_EX) | LOCK_NB) != 0) {
    if (inspecting && errno == EWOULDBLOCK) return {Code::kBusy, "metadata directory has a live owner"};
    return IoUtil::Error("disk directory already owned or lock unavailable");
  }
  if ((!expected_node.empty() && !MetadataEncoding::ValidStorageId(expected_node)) ||
      (!expected_disk.empty() && !MetadataEncoding::ValidStorageId(expected_disk)))
    return {Code::kInvalidArgument, "invalid storage identity"};
  IoUtil::Fd identity{::openat(fd(), DiskIdentityFormat::kName, O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
  if (identity.value >= 0) {
    struct stat st {};
    if (::fstat(identity.value, &st) < 0) return IoUtil::Error("stat disk.conf");
    if (!S_ISREG(st.st_mode) || st.st_size != DiskIdentityFormat::kRecordBytes)
      return IoUtil::Corrupt("invalid disk.conf size");
    DiskIdentityFormat::Record record;
    auto read = IoUtil::ReadAll(identity.value, record.data(), record.size());
    if (!read.ok()) return read;
    if (!DiskIdentityFormat::Decode({record.data(), record.size()}, disk_id_, node_id_, write_seq_limit_))
      return IoUtil::Corrupt("invalid disk.conf identity or checksum");
    if (!expected_node.empty() && node_id_ != expected_node)
      return {Code::kConflict, "disk owner mismatch: directory=" + directory + " disk_id=" + disk_id_ +
                                   " owner_node_id=" + node_id_ + " local_node_id=" + std::string(expected_node)};
    if (!expected_disk.empty() && disk_id_ != expected_disk)
      return {Code::kConflict, "disk data and metadata identities differ"};
    return {};
  }
  if (errno != ENOENT) return IoUtil::Error("open disk identity");
  if (!allow_create)
    return IoUtil::Corrupt("existing spdk blobstore requires matching disk.conf in the metadata directory");
  // Never silently assign a new identity to an existing store whose identity
  // file was lost. An interrupted first initialization can leave its temporary.
  const int scan_fd = ::openat(fd(), ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (scan_fd < 0) return IoUtil::Error("duplicate disk directory");
  DIR* entries = ::fdopendir(scan_fd);
  if (!entries) {
    const int error = errno;
    ::close(scan_fd);
    errno = error;
    return IoUtil::Error("scan disk directory");
  }
  bool nonempty = false;
  errno = 0;
  while (const auto* entry = ::readdir(entries)) {
    const std::string_view name(entry->d_name);
    if (name == DiskIdentityFormat::kTemporary) continue;
    if (name != "." && name != ".." && name != ".kyte.lock") {
      nonempty = true;
      break;
    }
  }
  const int scan_error = errno;
  ::closedir(entries);
  if (nonempty) return {Code::kCorruption, "disk identity missing from nonempty directory"};
  if (scan_error != 0) {
    errno = scan_error;
    return IoUtil::Error("read disk directory");
  }
  if (expected_disk.empty()) {
    auto r = StoreIdentity::RandomId(disk_id_);
    if (!r.ok()) return r;
  } else
    disk_id_ = expected_disk;
  node_id_ = expected_node;
  if (node_id_.empty()) {
    auto r = StoreIdentity::RandomId(node_id_);
    if (!r.ok()) return r;
  }
  auto published = Publish(fd(), disk_id_, node_id_, 0);
  created_ = published.ok();
  return published;
}

}  // namespace kyte::v2::local
