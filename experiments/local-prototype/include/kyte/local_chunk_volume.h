#pragma once
#include <thread>

#include "kyte/local_protected_io.h"
namespace kyte::v2 {
enum class LocalCrashPoint { kNone, kAfterFragments, kAfterRename };
// Durable one-chunk local integration prototype. Locks metadata directory for its
// lifetime; not a distributed metadata implementation or production on-disk ABI.
class LocalChunkVolume {
 public:
  LocalChunkVolume(std::string metadata_directory, std::vector<Disk> disks, uint64_t capacity);
  ~LocalChunkVolume();
  LocalChunkVolume(const LocalChunkVolume&) = delete;
  LocalChunkVolume& operator=(const LocalChunkVolume&) = delete;
  uint64_t Generation() const;
  uint64_t Write(uint64_t offset, const std::vector<uint8_t>& bytes, const Protection& protection,
                 uint64_t expected_generation, LocalCrashPoint crash = LocalCrashPoint::kNone);
  std::vector<uint8_t> Read(uint64_t offset, uint64_t size);

 private:
  struct Page {
    uint64_t receipt;  // Index of the write receipt backing this page.
    uint64_t offset;   // Byte offset in that receipt's logical data.
  };
  void CheckThread() const;
  void Load();
  void Save(LocalCrashPoint crash);
  std::string directory_;
  uint64_t capacity_;
  uint64_t generation_ = 0;
  std::vector<LocalWriteReceipt> receipts_;
  std::vector<Page> pages_;
  LocalProtectedIo io_;
  std::thread::id owner_;
  int lock_fd_ = -1;
  bool poisoned_ = false;
};
}  // namespace kyte::v2
