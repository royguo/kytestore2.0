#include "kyte/local_fragment_store.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <limits>
#include <stdexcept>
namespace kyte::v2 {
struct FragmentFileDescriptor {
  int fd;  // Owned file descriptor closed on scope exit.
  explicit FragmentFileDescriptor(int value) : fd(value) {
    if (fd < 0) throw std::runtime_error(std::strerror(errno));
  }
  ~FragmentFileDescriptor() { close(fd); }
  FragmentFileDescriptor(const FragmentFileDescriptor&) = delete;
  FragmentFileDescriptor& operator=(const FragmentFileDescriptor&) = delete;
};
static void ValidId(const std::string& s) {
  if (s.empty() || s.size() > 100) throw std::invalid_argument("invalid identifier");
  for (unsigned char c : s)
    if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_'))
      throw std::invalid_argument("invalid identifier");
}
static void Sync(int fd) {
  if (fsync(fd)) throw std::runtime_error(std::strerror(errno));
}
static void EnsureDirectory(const std::filesystem::path& path) {
  if (std::filesystem::exists(path)) {
    if (!std::filesystem::is_directory(path)) throw std::invalid_argument("disk path is not a directory");
    return;
  }
  const auto parent = path.parent_path();
  if (parent.empty() || parent == path) throw std::invalid_argument("invalid directory path");
  EnsureDirectory(parent);
  std::filesystem::create_directory(path);
  FragmentFileDescriptor directory(open(path.c_str(), O_RDONLY));
  Sync(directory.fd);
  FragmentFileDescriptor parent_directory(open(parent.c_str(), O_RDONLY));
  Sync(parent_directory.fd);
}
static void WriteAll(int fd, const uint8_t* p, size_t n) {
  while (n) {
    ssize_t r = write(fd, p, n);
    if (r < 0 && errno == EINTR) continue;
    if (r <= 0) throw std::runtime_error("write failed");
    p += r;
    n -= static_cast<size_t>(r);
  }
}
static void ReadAll(int fd, uint8_t* p, size_t n) {
  while (n) {
    ssize_t r = read(fd, p, n);
    if (r < 0 && errno == EINTR) continue;
    if (r <= 0) throw std::runtime_error("truncated fragment");
    p += r;
    n -= static_cast<size_t>(r);
  }
}
static uint64_t Hash(const std::vector<uint8_t>& b) {
  uint64_t h = 14695981039346656037ULL;
  for (uint8_t c : b) {
    h ^= c;
    h *= 1099511628211ULL;
  }
  return h;
}
static void Encode(uint8_t* p, uint64_t n) {
  for (int i = 0; i < 8; ++i) p[i] = uint8_t(n >> (8 * i));
}
static uint64_t Decode(const uint8_t* p) {
  uint64_t n = 0;
  for (int i = 0; i < 8; ++i) n |= uint64_t(p[i]) << (8 * i);
  return n;
}

LocalFragmentStore::LocalFragmentStore(std::vector<Disk> disks)
    : disks_(std::move(disks)), owner_(std::this_thread::get_id()) {
  if (disks_.empty()) throw std::invalid_argument("no disks");
  for (size_t i = 0; i < disks_.size(); ++i) {
    ValidId(disks_[i].id);
    if (disks_[i].path.empty()) throw std::invalid_argument("empty path");
    EnsureDirectory(std::filesystem::absolute(disks_[i].path));
    disks_[i].path = std::filesystem::canonical(disks_[i].path).string();
    for (size_t j = 0; j < i; ++j)
      if (disks_[i].id == disks_[j].id || disks_[i].path == disks_[j].path)
        throw std::invalid_argument("duplicate disk");
  }
}
void LocalFragmentStore::CheckThread() const {
  if (owner_ != std::this_thread::get_id()) throw std::logic_error("wrong owner thread");
}
std::string LocalFragmentStore::Path(const std::string& disk, const std::string& id) const {
  ValidId(id);
  for (const Disk& d : disks_)
    if (d.id == disk) return d.path + "/" + id;
  throw std::invalid_argument("unknown disk");
}
FragmentRef LocalFragmentStore::Put(const std::string& disk, const std::string& id, const std::vector<uint8_t>& bytes) {
  CheckThread();
  if (bytes.empty() || bytes.size() % kPageSize) throw std::invalid_argument("unaligned fragment");
  const std::string path = Path(disk, id);
  std::string pattern = path + ".tmp-XXXXXX";
  std::vector<char> name(pattern.begin(), pattern.end());
  name.push_back(0);
  FragmentFileDescriptor file(mkstemp(name.data()));
  try {
    uint8_t header[256] = {'K', 'Y', 'T', 'E', 'F', 'R', 'G', '2'};
    header[24] = uint8_t(id.size());
    header[25] = uint8_t(disk.size());
    std::memcpy(header + 26, id.data(), id.size());
    std::memcpy(header + 126, disk.data(), disk.size());
    Encode(header + 8, bytes.size());
    Encode(header + 16, Hash(bytes));
    WriteAll(file.fd, header, sizeof(header));
    WriteAll(file.fd, bytes.data(), bytes.size());
    Sync(file.fd);
    // link is an atomic publish-without-replacement on a single filesystem.
    if (link(name.data(), path.c_str())) throw std::runtime_error(std::strerror(errno));
    unlink(name.data());
    FragmentFileDescriptor dir(open(std::filesystem::path(path).parent_path().c_str(), O_RDONLY));
    Sync(dir.fd);
  } catch (...) {
    unlink(name.data());
    throw;
  }
  return {disk, id, bytes.size()};
}
std::vector<uint8_t> LocalFragmentStore::Read(const FragmentRef& ref) {
  CheckThread();
  if (!ref.bytes || ref.bytes % kPageSize || ref.bytes > std::numeric_limits<size_t>::max())
    throw std::invalid_argument("invalid fragment size");
  FragmentFileDescriptor file(open(Path(ref.disk_id, ref.id).c_str(), O_RDONLY | O_NOFOLLOW));
  uint8_t h[256];
  ReadAll(file.fd, h, sizeof(h));
  if (std::memcmp(h, "KYTEFRG2", 8) || Decode(h + 8) != ref.bytes || h[24] != ref.id.size() ||
      h[25] != ref.disk_id.size() || std::memcmp(h + 26, ref.id.data(), ref.id.size()) ||
      std::memcmp(h + 126, ref.disk_id.data(), ref.disk_id.size()))
    throw std::runtime_error("invalid fragment header");
  struct stat st {};
  if (fstat(file.fd, &st) || st.st_size < 256 || static_cast<uint64_t>(st.st_size - 256) != ref.bytes)
    throw std::runtime_error("fragment length mismatch");
  std::vector<uint8_t> bytes(static_cast<size_t>(ref.bytes));
  ReadAll(file.fd, bytes.data(), bytes.size());
  uint8_t tail;
  ssize_t r;
  do {
    r = read(file.fd, &tail, 1);
  } while (r < 0 && errno == EINTR);
  if (r != 0 || Hash(bytes) != Decode(h + 16)) throw std::runtime_error("fragment integrity failure");
  return bytes;
}
void LocalFragmentStore::Remove(const FragmentRef& ref) {
  CheckThread();
  auto path = Path(ref.disk_id, ref.id);
  if (unlink(path.c_str()) && errno != ENOENT) throw std::runtime_error(std::strerror(errno));
  FragmentFileDescriptor dir(open(std::filesystem::path(path).parent_path().c_str(), O_RDONLY));
  Sync(dir.fd);
}
}  // namespace kyte::v2
