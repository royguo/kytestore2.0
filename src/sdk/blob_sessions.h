#pragma once
#include <atomic>
#include <thread>

#include "blob_directory.h"

namespace kytestore::blob {
struct BlobWriterLease {
  BlobId id{};
  kyte::meta::SessionLease lease;
  std::atomic<uint64_t> expires{0};
  uint64_t renew_at = 0, reported_end = 0, reported_group = 0;
  std::mutex mutex;
  kyte::meta::WriterProgress progress;
  // Foreground ownership is serialized by the handle. Publication skips a
  // transition until its writes become visible under the short snapshot lock.
  struct Updating {
    explicit Updating(BlobWriterLease& w) : writer(w) {
      std::lock_guard lock(w.mutex);
      w.updating = true;
    }
    ~Updating() {
      std::lock_guard lock(writer.mutex);
      writer.updating = false;
    }
    BlobWriterLease& writer;
  };
  bool updating = false, ready = false;
  std::atomic<bool> closed{false};
};

// Renewal and optional progress publication share a clock across this SDK's
// writers. The scheduler never holds the writer lock during a metadata RPC.
class BlobSessions {
 public:
  BlobSessions(BlobDirectory& directory, memory::InstanceBudget& memory) : directory_(directory), stack_(memory) {}
  ~BlobSessions();
  Status Start(BlobId, const std::shared_ptr<BlobWriterLease>&);

 private:
  void Run();
  void Maintain(BlobWriterLease&);
  BlobDirectory& directory_;
  memory::InstanceBudget::Lease stack_;
  std::mutex mutex_;
  std::condition_variable wake_;
  std::vector<std::weak_ptr<BlobWriterLease>> writers_;
  std::thread worker_;
  std::atomic<bool> stopping_{false};
};
}  // namespace kytestore::blob
