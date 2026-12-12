#pragma once

#include <rocksdb/file_system.h>

#include <map>
#include <mutex>
#include <thread>

namespace kytestore_rocksdb {
// One tracker per Secondary. A zero-byte failure at the previous EOF can permanently stop RocksDB's
// WAL reader without updating its reporter. The reader stays relevant until MANIFEST replay retires it.
class SecondaryWal {
 public:
  enum class Phase { Open, CatchUp };

  class Replay {
   public:
    Replay(SecondaryWal& wal, Phase phase) : wal_(wal), serial_(wal.serial_) {
      std::lock_guard lock(wal_.mutex_);
      wal_.thread_ = std::this_thread::get_id();
      wal_.phase_ = phase;
      wal_.current_ = rocksdb::Status::OK();
    }
    ~Replay() {
      std::lock_guard lock(wal_.mutex_);
      wal_.thread_ = {};
    }
    rocksdb::Status Result(rocksdb::Status upstream) const {
      if (!upstream.ok()) return upstream;
      std::lock_guard lock(wal_.mutex_);
      if (!wal_.current_.ok()) return wal_.current_;
      if (!wal_.failed_.empty()) return wal_.failed_.begin()->second;
      return upstream;
    }

   private:
    SecondaryWal& wal_;                    // DB-owned tracker for this synchronous replay.
    std::unique_lock<std::mutex> serial_;  // Covers the upstream call and its result check.
  };

  // Other APIs can inspect numbered logs on the same FileSystem. Only replay owns persistent WAL readers.
  bool Replaying() const {
    std::lock_guard lock(mutex_);
    return thread_ == std::this_thread::get_id();
  }
  bool CanRetry() const {
    std::lock_guard lock(mutex_);
    return thread_ == std::this_thread::get_id() && phase_ == Phase::CatchUp;
  }

  void Failed(const rocksdb::FSSequentialFile* file, const rocksdb::Status& status) {
    std::lock_guard lock(mutex_);
    failed_.try_emplace(file, status);
    if (current_.ok()) current_ = status;
  }
  void Retire(const rocksdb::FSSequentialFile* file) {
    std::lock_guard lock(mutex_);
    failed_.erase(file);
  }

 private:
  std::mutex serial_;          // One replay at a time, never taken by a file callback.
  mutable std::mutex mutex_;   // Protects replay state and file lifetime notifications.
  std::thread::id thread_;     // Opening or catch-up thread, empty outside replay.
  Phase phase_ = Phase::Open;  // Initial open must expose its first read failure.
  rocksdb::Status current_;    // First failure in this replay, even if the reader was immediately released.
  std::map<const rocksdb::FSSequentialFile*, rocksdb::Status> failed_;  // Live reader to its first terminal error.
};
}  // namespace kytestore_rocksdb
