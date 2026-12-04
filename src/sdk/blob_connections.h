#pragma once
#include <sys/uio.h>

#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <span>

#include "blob_condition.h"
#include "blob_directory.h"
#include "blob_disk_health.h"
#include "blob_metrics.h"
#include "blob_read_health.h"
#include "blob_rpc_slots.h"
#include "kytestore/chunk_sdk.h"
#include "kytestore/protocol/disk_seal.h"

namespace kytestore::blob {
struct BlobRuntime;
class BlobConnections {
 public:
  BlobConnections(BlobRuntime& owner, BlobDirectory& directory, BlobMetrics& metrics, memory::InstanceBudget& memory,
                  uint32_t timeout_ms, uint32_t cooldown_ms, uint32_t threads, uint32_t depth, uint32_t lanes = 1)
      : owner_(owner),
        directory_(directory),
        metrics_(metrics),
        memory_(memory),
        timeout_us_(uint64_t(timeout_ms) * 1000),
        health_(uint64_t(cooldown_ms) * 1000, memory::InstanceBudget::Lease(memory)),
        disk_health_(uint64_t(cooldown_ms) * 1000, memory),
        threads_(threads),
        depth_(depth),
        lanes_(std::min(depth, lanes)),
        pool_charge_(memory) {}
  struct NetworkStats {
    uint32_t threads = 0;  // Number of configured network threads.
    uint32_t active = 0;   // Physical requests currently active.
    uint32_t peak = 0;     // Peak physical request concurrency.
    uint32_t limit = 0;    // SDK-wide in-flight RPC cap.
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
              bool& skipped, BlobRpcSlots* slots = nullptr);
  Status Read(BlobId, const kyte::meta::ReadSlice::Unit&, uint64_t offset, std::span<const iovec> output, size_t length,
              bool probe, bool& skipped, BlobRpcSlots* slots, bool localize_range_fault = false);
  bool HasCoolingDisks() const noexcept { return disk_health_.Cooling(); }
  using Unit = kyte::meta::ReadSlice::Unit;
  Status CheckDisk(BlobId, const Unit&, const std::shared_ptr<ChunkSdk>& bound = {}, bool last_read_source = false);
  void ObserveDiskFailure(BlobId, const Unit&, kytestore_status_t cause) noexcept;
  size_t RpcLimit() const { return depth_; }
  void RejectRedoRange(const kyte::meta::ReadSlice::Unit& source, uint64_t at, size_t length) {
    health_.Finish({}, source, at, length, KYTESTORE_CRC_FAILED);
  }
  Status Get(const ChunkServerTarget&, const ChunkServerEndpoint&, BlobId, std::shared_ptr<ChunkSdk>&,
             bool* dialed = nullptr);
  Status NotifySeals(BlobId, const ChunkServerTarget&, const ChunkServerEndpoint&, std::span<const protocol::DiskSeal>);
  Status NotifyDelete(BlobId, const kyte::meta::DetachedUnit&);
  unsigned Prefer(const kyte::meta::ReadSlice&, uint64_t candidates);

 private:
  struct Entry {
    Entry(std::string node, uint64_t score, memory::InstanceBudget::Lease credit)
        : charge(std::move(credit)), node_id(std::move(node)), rank(score) {}
    memory::InstanceBudget::Lease charge;  // Memory reservation for this cached connection.
    std::string node_id;                   // Expected owner of the disk.
    uint64_t rank;                         // SDK-local preference among equivalent sources.
    std::shared_ptr<ChunkSdk> client;      // Shared bound Chunk Client.
    Status status;                         // Outcome of the connection attempt.
    BlobCondition ready;                   // Notifies concurrent callers waiting for the dial.
    bool connecting = true;                // One caller is establishing the connection.
  };
  void RequestCheck(BlobId, const Unit&, uint64_t read_end) noexcept;
  std::shared_ptr<Entry> RetireIdle();  // Caller holds mutex_; destroy the result outside the lock.
  Status Connect(const ChunkServerTarget&, ChunkServerEndpoint, BlobId, std::shared_ptr<ChunkSdk>&, bool*);
  BlobRuntime& owner_;
  BlobDirectory& directory_;
  BlobMetrics& metrics_;
  memory::InstanceBudget& memory_;
  const uint64_t timeout_us_;
  BlobReadHealth health_;
  BlobDiskHealth disk_health_;
  const uint32_t threads_, depth_, lanes_;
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
