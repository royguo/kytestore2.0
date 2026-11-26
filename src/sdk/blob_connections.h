#pragma once
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>

#include "blob_condition.h"
#include "blob_directory.h"
#include "blob_metrics.h"
#include "blob_read_health.h"
#include "kytestore/chunk_sdk.h"

namespace kytestore::blob {
class BlobConnections {
 public:
  BlobConnections(BlobDirectory& directory, BlobMetrics& metrics, memory::InstanceBudget& memory, uint32_t timeout_ms,
                  uint32_t cooldown_ms, uint32_t threads, uint32_t depth)
      : directory_(directory),
        metrics_(metrics),
        memory_(memory),
        timeout_us_(uint64_t(timeout_ms) * 1000),
        health_(uint64_t(cooldown_ms) * 1000, memory::InstanceBudget::Lease(memory)),
        threads_(threads),
        depth_(depth),
        pool_charge_(memory) {}
  struct NetworkStats {
    uint32_t threads = 0, active = 0, peak = 0, limit = 0;
  };
  NetworkStats Stats() const {
#ifdef KYTE_BLOB_DATA_CLIENT
    std::lock_guard lock(pool_mutex_);
    auto stats = kytestore_io_pool_stats(pool_.get());
    return {stats.threads, stats.active, stats.peak, depth_};
#else
    return {};
#endif
  }
  Status Read(BlobId, const kyte::meta::ReadSlice::Unit&, uint64_t offset, char* output, size_t length, bool probe,
              bool& skipped);
  void RejectRedoRange(const kyte::meta::ReadSlice::Unit& source, uint64_t at, size_t length) {
    health_.Finish({}, source, at, length, KYTESTORE_CRC_FAILED);
  }
  Status Get(const ChunkServerTarget&, const ChunkServerEndpoint&, BlobId, std::shared_ptr<ChunkSdk>&,
             bool* dialed = nullptr);
  unsigned Prefer(const kyte::meta::ReadSlice&, uint64_t candidates);

 private:
  struct Entry {
    Entry(std::string node, uint64_t score, memory::InstanceBudget::Lease credit)
        : charge(std::move(credit)), node_id(std::move(node)), rank(score) {}
    memory::InstanceBudget::Lease charge;
    std::string node_id;
    uint64_t rank;
    std::shared_ptr<ChunkSdk> client;
    Status status;
    BlobCondition ready;
    bool connecting = true;
  };
  std::shared_ptr<Entry> RetireIdle();  // Caller holds mutex_; destroy the result outside the lock.
  Status Connect(const ChunkServerTarget&, ChunkServerEndpoint, BlobId, std::shared_ptr<ChunkSdk>&, bool*);
  BlobDirectory& directory_;
  BlobMetrics& metrics_;
  memory::InstanceBudget& memory_;
  const uint64_t timeout_us_;
  BlobReadHealth health_;
  const uint32_t threads_, depth_;
  memory::InstanceBudget::Lease pool_charge_;
#ifdef KYTE_BLOB_DATA_CLIENT
  Status EnsurePool();
  mutable std::mutex pool_mutex_;
  std::unique_ptr<kytestore_io_pool, decltype(&kytestore_io_pool_destroy)> pool_{nullptr, kytestore_io_pool_destroy};
#endif
  const uint64_t affinity_ = kyte::protocol::ReadSources::Start();
  std::mutex mutex_;
  std::map<std::string, std::shared_ptr<Entry>> clients_;
};

}  // namespace kytestore::blob
