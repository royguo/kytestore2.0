#include "kyte/local_chunk_volume.h"

#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <unordered_map>
namespace kyte::v2 {
namespace {
constexpr uint64_t kHole = std::numeric_limits<uint64_t>::max();
void SyncFd(int fd) {
  if (fsync(fd)) throw std::runtime_error("metadata fsync failed");
}
void Parse(bool success) {
  if (!success) throw std::runtime_error("invalid manifest");
}
uint64_t HashText(const std::string& value) {
  uint64_t h = 14695981039346656037ULL;
  for (unsigned char c : value) {
    h ^= c;
    h *= 1099511628211ULL;
  }
  return h;
}
}  // namespace
LocalChunkVolume::LocalChunkVolume(std::string directory, std::vector<Disk> disks, uint64_t capacity)
    : directory_(std::move(directory)), capacity_(capacity), io_(std::move(disks)), owner_(std::this_thread::get_id()) {
  // Keep this prototype bounded: 4 GiB logical chunk, 1M page-map entries.
  if (!capacity || capacity % kPageSize || capacity > (1ULL << 32))
    throw std::invalid_argument("capacity must be aligned and <=4GiB");
  // Reuse the local store's durable directory-provisioning implementation.
  LocalFragmentStore provision({{"manifest", directory_}});
  directory_ = std::filesystem::canonical(directory_).string();
  lock_fd_ = open((directory_ + "/lock").c_str(), O_CREAT | O_RDWR | O_NOFOLLOW, 0600);
  if (lock_fd_ < 0) throw std::runtime_error("open lock failed");
  if (flock(lock_fd_, LOCK_EX | LOCK_NB)) {
    close(lock_fd_);
    lock_fd_ = -1;
    throw std::runtime_error("volume already owned");
  }
  try {
    if (std::filesystem::exists(directory_ + "/manifest"))
      Load();
    else {
      pages_.assign(capacity / kPageSize, {kHole, 0});
      Save(LocalCrashPoint::kNone);
    }
  } catch (...) {
    close(lock_fd_);
    lock_fd_ = -1;
    throw;
  }
}
LocalChunkVolume::~LocalChunkVolume() {
  if (lock_fd_ >= 0) close(lock_fd_);
}
void LocalChunkVolume::CheckThread() const {
  if (poisoned_) throw std::runtime_error("ambiguous commit: reopen volume before further operations");
  if (owner_ != std::this_thread::get_id()) throw std::logic_error("wrong owner thread");
}
uint64_t LocalChunkVolume::Generation() const {
  CheckThread();
  return generation_;
}
void LocalChunkVolume::Load() {
  std::ifstream file(directory_ + "/manifest", std::ios::binary);
  std::string magic;
  uint64_t expected_hash;
  Parse(bool(file >> magic >> expected_hash));
  Parse(magic == "KYTELOCAL1");
  Parse(file.get() == '\n');
  std::ostringstream buffer;
  buffer << file.rdbuf();
  const std::string payload = buffer.str();
  Parse(HashText(payload) == expected_hash);
  std::istringstream in(payload);
  uint64_t capacity, receipt_count, page_count;
  Parse(bool(in >> capacity >> generation_ >> receipt_count >> page_count));
  Parse(capacity == capacity_ && page_count == capacity / kPageSize && receipt_count <= 1000000);
  receipts_.clear();
  pages_.clear();
  for (uint64_t r = 0; r < receipt_count; ++r) {
    unsigned kind, k, m;
    uint64_t count;
    LocalWriteReceipt receipt;
    Parse(bool(in >> kind >> k >> m >> receipt.logical_bytes >> std::quoted(receipt.codec) >> receipt.codec_version >>
               count));
    Parse(kind <= 1 && k <= 255 && m <= 255 && count == k + m && count <= 255);
    receipt.protection = {static_cast<ProtectionKind>(kind), static_cast<uint16_t>(k), static_cast<uint16_t>(m)};
    receipt.protection.Validate();
    Parse(receipt.logical_bytes <= capacity_);
    const uint64_t shard_bytes = receipt.protection.PhysicalBytes(receipt.logical_bytes) / count;
    std::vector<bool> seen(count, false);
    for (uint64_t i = 0; i < count; ++i) {
      LocalShardReceipt shard;
      Parse(bool(in >> shard.index >> std::quoted(shard.fragment.disk_id) >> std::quoted(shard.fragment.id) >>
                 shard.fragment.bytes >> shard.checksum));
      Parse(shard.index < count && !seen[shard.index] && shard.fragment.bytes == shard_bytes);
      seen[shard.index] = true;
      receipt.shards.push_back(std::move(shard));
    }
    Parse(receipt.codec_version == 1 && receipt.codec == (kind == 0 ? "replica" : "cauchy-gf256-11d"));
    receipts_.push_back(std::move(receipt));
  }
  for (uint64_t i = 0; i < page_count; ++i) {
    Page page;
    Parse(bool(in >> page.receipt >> page.offset));
    if (page.receipt == kHole)
      Parse(page.offset == 0);
    else {
      Parse(page.receipt < receipts_.size());
      const uint64_t bytes = receipts_[page.receipt].logical_bytes;
      Parse(page.offset % kPageSize == 0 && page.offset < bytes && bytes - page.offset >= kPageSize);
    }
    pages_.push_back(page);
  }
  in >> std::ws;
  Parse(in.eof());
}
void LocalChunkVolume::Save(LocalCrashPoint crash) {
  std::ostringstream out;
  out << capacity_ << ' ' << generation_ << ' ' << receipts_.size() << ' ' << pages_.size() << '\n';
  for (const auto& receipt : receipts_) {
    out << static_cast<unsigned>(receipt.protection.kind) << ' ' << receipt.protection.data << ' '
        << receipt.protection.parity << ' ' << receipt.logical_bytes << ' ' << std::quoted(receipt.codec) << ' '
        << receipt.codec_version << ' ' << receipt.shards.size() << '\n';
    for (const auto& shard : receipt.shards)
      out << shard.index << ' ' << std::quoted(shard.fragment.disk_id) << ' ' << std::quoted(shard.fragment.id) << ' '
          << shard.fragment.bytes << ' ' << shard.checksum << '\n';
  }
  for (const auto& page : pages_) out << page.receipt << ' ' << page.offset << '\n';
  const std::string payload = out.str();
  const std::string wire = "KYTELOCAL1 " + std::to_string(HashText(payload)) + "\n" + payload;
  std::string pattern = directory_ + "/manifest.tmp-XXXXXX";
  std::vector<char> name(pattern.begin(), pattern.end());
  name.push_back(0);
  int fd = mkstemp(name.data());
  if (fd < 0) throw std::runtime_error("create manifest failed");
  try {
    size_t done = 0;
    while (done < wire.size()) {
      ssize_t n = write(fd, wire.data() + done, wire.size() - done);
      if (n < 0 && errno == EINTR) continue;
      if (n <= 0) throw std::runtime_error("manifest write failed");
      done += n;
    }
    SyncFd(fd);
    close(fd);
    fd = -1;
    if (rename(name.data(), (directory_ + "/manifest").c_str())) throw std::runtime_error("manifest publish failed");
    if (crash == LocalCrashPoint::kAfterRename) _exit(86);
    int dir = open(directory_.c_str(), O_RDONLY);
    if (dir < 0) throw std::runtime_error("open metadata dir failed");
    try {
      SyncFd(dir);
    } catch (...) {
      close(dir);
      throw;
    }
    close(dir);
  } catch (...) {
    if (fd >= 0) close(fd);
    unlink(name.data());
    throw;
  }
}
uint64_t LocalChunkVolume::Write(uint64_t offset, const std::vector<uint8_t>& bytes, const Protection& protection,
                                 uint64_t expected_generation, LocalCrashPoint crash) {
  CheckThread();
  ValidateRange(capacity_, offset, bytes.size());
  if (expected_generation != generation_) throw std::runtime_error("generation conflict");
  if (generation_ == std::numeric_limits<uint64_t>::max()) throw std::runtime_error("generation exhausted");
  // mkstemp gives a collision-resistant write ID without reusing failed generation IDs.
  std::string pattern = directory_ + "/intent-XXXXXX";
  std::vector<char> name(pattern.begin(), pattern.end());
  name.push_back(0);
  int fd = mkstemp(name.data());
  if (fd < 0) throw std::runtime_error("create write intent ID failed");
  close(fd);
  const std::string id = std::filesystem::path(name.data()).filename().string();
  auto receipt = io_.Write(id, bytes, protection);
  if (crash == LocalCrashPoint::kAfterFragments) _exit(86);
  const uint64_t index = receipts_.size();
  receipts_.push_back(std::move(receipt));
  for (uint64_t i = 0; i < bytes.size() / kPageSize; ++i) pages_[offset / kPageSize + i] = {index, i * kPageSize};
  ++generation_;
  try {
    Save(crash);
  } catch (...) {
    poisoned_ = true;
    throw;
  }
  unlink(name.data());
  return generation_;
}
std::vector<uint8_t> LocalChunkVolume::Read(uint64_t offset, uint64_t size) {
  CheckThread();
  ValidateRange(capacity_, offset, size);
  std::vector<uint8_t> result(static_cast<size_t>(size), 0);
  std::unordered_map<uint64_t, std::vector<uint8_t>> reads;
  for (uint64_t i = 0; i < size / kPageSize; ++i) {
    const Page& page = pages_[offset / kPageSize + i];
    if (page.receipt == kHole) continue;
    auto it = reads.find(page.receipt);
    if (it == reads.end()) it = reads.emplace(page.receipt, io_.Read(receipts_.at(page.receipt))).first;
    std::copy_n(it->second.begin() + page.offset, kPageSize, result.begin() + i * kPageSize);
  }
  return result;
}
}  // namespace kyte::v2
